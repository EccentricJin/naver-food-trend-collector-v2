import {
  kafka,
  searchNaver,
  CompressionTypes,
  TOPIC,
  sleep,
  stripHtml,
  postToBackend,
  INGREDIENT_CODE_MAP,
  type NaverShopItem,
} from "./lib.js";

interface Ingredient {
  name: string;
  shopKeywords: string[];
  newsKeywords: string[];
}

const ingredients: Ingredient[] = [
  {
    name: "피스타치오",
    shopKeywords: ["피스타치오 분태", "피스타치오 페이스트", "피스타치오 1kg"],
    newsKeywords: ["피스타치오 가격", "피스타치오 시세"],
  },
  {
    name: "카다이프",
    shopKeywords: ["카다이프면", "카다이프 반죽", "카타이피"],
    newsKeywords: ["카다이프 가격", "카다이프 재료"],
  },
  {
    name: "다크초콜릿",
    shopKeywords: ["다크초콜릿 커버춰", "발로나 다크초콜릿", "까레보 다크초콜릿"],
    newsKeywords: ["초콜릿 원재료 가격", "카카오 가격 동향"],
  },
  {
    name: "타히니",
    shopKeywords: ["타히니 페이스트", "참깨 페이스트 타히니"],
    newsKeywords: ["타히니 가격"],
  },
  {
    name: "버터",
    shopKeywords: ["무염버터 450g", "앵커버터", "이즈니버터", "버터 베이킹용"],
    newsKeywords: ["버터 가격 동향 2025", "버터 시세"],
  },
  {
    name: "설탕",
    shopKeywords: ["백설탕 1kg", "설탕 베이킹"],
    newsKeywords: ["설탕 가격 동향"],
  },
  {
    name: "밀가루",
    shopKeywords: ["박력분 1kg", "강력분 베이킹용"],
    newsKeywords: ["밀가루 가격 동향"],
  },
  {
    name: "달걀",
    shopKeywords: ["계란 30구", "달걀 대란"],
    newsKeywords: ["달걀 가격 동향 2025", "계란 시세"],
  },
  {
    name: "바닐라",
    shopKeywords: ["바닐라 익스트랙", "바닐라빈 페이스트"],
    newsKeywords: ["바닐라 가격"],
  },
  {
    name: "두바이쿠키완제품",
    shopKeywords: ["두바이 초콜릿 쿠키", "두바이 쫀득 쿠키 완제품"],
    newsKeywords: ["두바이 쿠키 가격 비교"],
  },
];

async function main() {
  const producer = kafka.producer();
  await producer.connect();

  let totalMessages = 0;
  let totalEc2Prices = 0;
  let totalEc2News = 0;

  for (const ingredient of ingredients) {
    console.log(`\n${"─".repeat(50)}`);
    console.log(`🧈 재료: ${ingredient.name}`);
    console.log("─".repeat(50));

    // 재료별 평균가를 누적할 변수 (모든 shop 키워드의 가격을 합산)
    const allPrices: number[] = [];

    // 쇼핑 검색 (가격 데이터)
    for (const keyword of ingredient.shopKeywords) {
      try {
        const data = await searchNaver<NaverShopItem>("shop", keyword, 50);
        const items = data.items || [];
        if (items.length === 0) {
          console.log(`  ⏭️  [shop] "${keyword}" - 결과 없음`);
          continue;
        }

        const prices = items.map((i) => parseInt(i.lprice)).filter((p) => p > 0);
        const minPrice = prices.length > 0 ? Math.min(...prices) : 0;
        const maxPrice = prices.length > 0 ? Math.max(...prices) : 0;
        const avgPrice =
          prices.length > 0
            ? Math.round(prices.reduce((a, b) => a + b, 0) / prices.length)
            : 0;

        // 전체 가격 누적
        allPrices.push(...prices);

        // Kafka 전송
        const messages = items.map((item, idx) => ({
          key: `ingredient:${ingredient.name}:shop:${keyword}:${idx}`,
          value: JSON.stringify({
            type: "ingredient_price",
            category: "두바이쿠키재료",
            ingredient: ingredient.name,
            keyword,
            searchType: "shop",
            requestedAt: new Date().toISOString(),
            priceStats: { min: minPrice, max: maxPrice, avg: avgPrice, count: prices.length },
            item,
          }),
          headers: {
            source: "naver-ingredient-collector",
            category: "두바이쿠키재료",
            ingredient: ingredient.name,
            searchType: "shop",
            query: keyword,
          },
        }));

        await producer.send({ topic: TOPIC, compression: CompressionTypes.GZIP, messages });

        totalMessages += messages.length;
        console.log(
          `  ✅ [shop] "${keyword}" - ${items.length}건 (최저 ${minPrice.toLocaleString()}원 / 평균 ${avgPrice.toLocaleString()}원 / 최고 ${maxPrice.toLocaleString()}원)`,
        );
        await sleep(100);
      } catch (e) {
        console.log(`  ❌ [shop] "${keyword}" - ${(e as Error).message}`);
      }
    }

    // EC2 백엔드 전송: 재료별 평균가 → 가격 일봉
    const ingredientCode = INGREDIENT_CODE_MAP[ingredient.name];
    if (ingredientCode && allPrices.length > 0) {
      const overallAvg = Math.round(allPrices.reduce((a, b) => a + b, 0) / allPrices.length);
      try {
        await postToBackend("/api/prices/daily", {
          ingredientCode,
          price: overallAvg,
          source: "naver_shop",
        });
        totalEc2Prices++;
        console.log(`  📈 [EC2] ${ingredient.name}(${ingredientCode}) 평균가 ${overallAvg.toLocaleString()}원 전송`);
      } catch (ec2Err) {
        console.log(`  [EC2] 가격 전송 오류: ${(ec2Err as Error).message}`);
      }
    }

    // 뉴스 검색 (가격 동향)
    for (const keyword of ingredient.newsKeywords) {
      try {
        const data = await searchNaver("news", keyword, 30);
        const items = data.items || [];
        if (items.length === 0) {
          console.log(`  ⏭️  [news] "${keyword}" - 결과 없음`);
          continue;
        }

        // Kafka 전송
        const messages = items.map((item, idx) => ({
          key: `ingredient:${ingredient.name}:news:${keyword}:${idx}`,
          value: JSON.stringify({
            type: "ingredient_news",
            category: "두바이쿠키재료",
            ingredient: ingredient.name,
            keyword,
            searchType: "news",
            requestedAt: new Date().toISOString(),
            item,
          }),
          headers: {
            source: "naver-ingredient-collector",
            category: "두바이쿠키재료",
            ingredient: ingredient.name,
            searchType: "news",
            query: keyword,
          },
        }));

        await producer.send({ topic: TOPIC, compression: CompressionTypes.GZIP, messages });

        // EC2 백엔드 전송: 뉴스 기사 배치
        try {
          const newsItems = items
            .map((item: any) => {
              let publishedAt: string | null = null;
              if (item.pubDate) {
                try {
                  publishedAt = new Date(item.pubDate).toISOString().replace("Z", "");
                } catch { /* skip */ }
              }

              let publisher: string | null = null;
              if (item.originallink) {
                try {
                  publisher = new URL(item.originallink).hostname;
                } catch { /* skip */ }
              }

              return {
                title: stripHtml(item.title ?? ""),
                url: item.originallink ?? item.link ?? "",
                source: "naver",
                publisher,
                summary: stripHtml(item.description ?? ""),
                publishedAt,
              };
            })
            .filter((n) => n.title && n.url);

          if (newsItems.length > 0) {
            await postToBackend("/api/internal/news/articles/batch", { items: newsItems });
            totalEc2News += newsItems.length;
          }
        } catch (ec2Err) {
          console.log(`  [EC2] 뉴스 전송 오류: ${(ec2Err as Error).message}`);
        }

        totalMessages += messages.length;
        console.log(`  ✅ [news] "${keyword}" - ${items.length}건`);
        await sleep(100);
      } catch (e) {
        console.log(`  ❌ [news] "${keyword}" - ${(e as Error).message}`);
      }
    }

    // 블로그 검색 (레시피/가격 후기)
    try {
      const blogKeyword = `두바이쿠키 ${ingredient.name} 가격`;
      const data = await searchNaver("blog", blogKeyword, 30);
      const items = data.items || [];
      if (items.length > 0) {
        // Kafka 전송
        const messages = items.map((item, idx) => ({
          key: `ingredient:${ingredient.name}:blog:${idx}`,
          value: JSON.stringify({
            type: "ingredient_blog",
            category: "두바이쿠키재료",
            ingredient: ingredient.name,
            keyword: blogKeyword,
            searchType: "blog",
            requestedAt: new Date().toISOString(),
            item,
          }),
          headers: {
            source: "naver-ingredient-collector",
            category: "두바이쿠키재료",
            ingredient: ingredient.name,
            searchType: "blog",
            query: blogKeyword,
          },
        }));

        await producer.send({ topic: TOPIC, compression: CompressionTypes.GZIP, messages });

        // EC2 백엔드 전송: 블로그 기사 배치
        try {
          const blogItems = items
            .map((item: any) => ({
              title: stripHtml(item.title ?? ""),
              url: item.link ?? "",
              source: "naver",
              publisher: item.bloggername ?? null,
              summary: stripHtml(item.description ?? ""),
              publishedAt: item.postdate
                ? `${item.postdate.slice(0, 4)}-${item.postdate.slice(4, 6)}-${item.postdate.slice(6, 8)}T00:00:00`
                : null,
            }))
            .filter((n) => n.title && n.url);

          if (blogItems.length > 0) {
            await postToBackend("/api/internal/news/articles/batch", { items: blogItems });
            totalEc2News += blogItems.length;
          }
        } catch (ec2Err) {
          console.log(`  [EC2] 블로그 전송 오류: ${(ec2Err as Error).message}`);
        }

        totalMessages += messages.length;
        console.log(`  ✅ [blog] "${blogKeyword}" - ${items.length}건`);
      }
      await sleep(100);
    } catch (e) {
      console.log(`  ❌ [blog] - ${(e as Error).message}`);
    }
  }

  await producer.disconnect();

  console.log(`\n${"=".repeat(60)}`);
  console.log("📊 두바이 쫀득 쿠키 재료 가격 수집 완료");
  console.log("=".repeat(60));
  console.log(`  총 Kafka 메시지: ${totalMessages}건`);
  console.log(`  저장 토픽: ${TOPIC}`);
  console.log(`  EC2 가격 전송: ${totalEc2Prices}건`);
  console.log(`  EC2 뉴스 전송: ${totalEc2News}건`);
  console.log("=".repeat(60));
}

main().catch((e) => {
  console.error("치명적 오류:", (e as Error).message);
  process.exit(1);
});
