import Foundation

extension YFinanceClient {
    private static let newsGraphQLURL = URL(string: "https://nexus-finance-prod.media.yahoo.com/")!

    private static let newsGraphQLQuery = """
    query FinanceTickerListNews($listInput: LightyearListInput!, $clientContext: ClientContext!, $mlRecsInput: MLRecsInput!, $gqlContext: [GqlContext] = [], $imageResize: [ImageResizeInput!]! = [], $mlRecsFirst: Int, $after: String) {
      lightyearList: financeTickerList(list_input: $listInput, cc: $clientContext) {
        main: mlRecsStream(mlRecsInput: $mlRecsInput, first: $mlRecsFirst, after: $after) {
          edges { node { asset(gqlContext: $gqlContext) {
            __typename
            ... on Story { id: uuid title previewUrl(cc: $clientContext) isPremiumNews contentAttributes { ...Attrs } finance { ...Tickers } }
            ... on Video { id: uuid title previewUrl(cc: $clientContext) contentAttributes { ...Attrs } finance { ...Tickers } }
            ... on Outlink { id: uuid title: headline description displayTime url provider { displayName url } contentAttributes { thumbnail { ...Image } } }
          } } }
          pageInfo { hasNextPage endCursor }
        }
      }
    }
    fragment Image on Image { url height width resized(resizeInput: $imageResize) { url height width transformLabel } }
    fragment Attrs on ContentAttributes {
      description summary publishTime displayTime isHosted canonicalUrl clickthroughUrl(cc: $clientContext)
      provider { displayName url } thumbnail { ...Image }
    }
    fragment Tickers on Finance { stockTickers { symbol } }
    """

    func tickerNewsGraphQL(
        symbol: String,
        count: Int,
        tab: String,
        lang: String,
        region: String
    ) async throws -> YFJSONValue {
        let listNames = [
            "all": "all",
            "news": "news",
            "press releases": "pressrelease",
        ]
        guard let listName = listNames[tab.lowercased()] else {
            throw YFinanceError.invalidRequest("Invalid tab: \(tab)")
        }

        let requestedCount = max(count, 0)
        guard requestedCount > 0 else {
            return Self.newsEnvelope([])
        }

        let effectiveLang = lang.trimmingCharacters(in: .whitespacesAndNewlines)
        let effectiveRegion = region.trimmingCharacters(in: .whitespacesAndNewlines).uppercased()
        guard !effectiveLang.isEmpty, !effectiveRegion.isEmpty else {
            throw YFinanceError.invalidRequest("News locale cannot be empty")
        }

        try Task.checkCancellation()
        let cacheKey = YFNewsResponseCache.Key(
            symbol: symbol,
            count: requestedCount,
            tab: listName,
            lang: effectiveLang,
            region: effectiveRegion
        )
        if let cached = await YFNewsResponseCache.shared.value(for: cacheKey, owner: self) {
            try Task.checkCancellation()
            return cached
        }
        var cacheable = true

        let slug = "list=finance-\(effectiveRegion)-\(effectiveLang)-ticker-\(listName)"
        let baseVariables: [String: YFJSONValue] = [
            "clientContext": .object([
                "device": .string("desktop"),
                "lang": .string(effectiveLang),
                "region": .string(effectiveRegion),
                "site": .string("finance"),
            ]),
            "gqlContext": .array([
                .object(["listAlias": .string(slug)]),
            ]),
            "imageResize": .array([
                .object([
                    "operations": .array([.string("resizefill_w170_h128")]),
                    "transformLabel": .string("170x128"),
                ]),
            ]),
            "listInput": .object([
                "disableDedupe": .bool(false),
                "enableBlockedContent": .bool(false),
                "enableQueryTimeLicenseCheck": .bool(true),
                "filterClientContext": .bool(false),
                "getFullList": .bool(true),
                "queryVariables": .object([
                    "tickerSymbol": .array([.string(symbol)]),
                ]),
                "slug": .string(slug),
            ]),
            "mlRecsInput": .object([
                "count": .number(200),
                "instance": .string("FINANCE"),
                "rankInput": .object([
                    "financeQuoteNewsV2": .object([
                        "aboutnessWeight": .number(0),
                        "boostDurationHours": .number(16),
                        "halfLifeHours": .number(24),
                        "recencyWeight": .number(1),
                        "tickerSymbol": .array([.string(symbol)]),
                    ]),
                ]),
            ]),
        ]

        var news: [YFJSONValue] = []
        var seenIDs: Set<String> = []
        var seenCursors: Set<String> = []
        var after: String?
        let batches = requestedCount / 10 + (requestedCount % 10 == 0 ? 0 : 1)
        let maxPages = max(5, batches * 2)
        var pagesFetched = 0

        while news.count < requestedCount, pagesFetched < maxPages {
            pagesFetched += 1
            var variables = baseVariables
            variables["mlRecsFirst"] = .number(Double(requestedCount - news.count))
            variables["after"] = after.map(YFJSONValue.string) ?? .null

            let body: YFJSONValue = .object([
                "operationName": .string("FinanceTickerListNews"),
                "query": .string(Self.newsGraphQLQuery),
                "variables": .object(variables),
            ])

            let response = try await rawPost(
                url: Self.newsGraphQLURL,
                body: body,
                headers: ["x-yahoo-cg-client-name": "finance"]
            )

            cacheable = cacheable && YFNewsResponseCache.isSuccessfulPage(response)
            let stream = response["data"]?["lightyearList"]?["main"]
            let edges = stream?["edges"]?.arrayValue ?? []

            for edge in edges {
                if let article = Self.normalizedNewsAsset(edge["node"]?["asset"]) {
                    // Preserve missing/malformed IDs rather than conflating unrelated
                    // articles. Keep the first occurrence of a real Yahoo UUID.
                    if let id = article["id"]?.stringValue, !id.isEmpty,
                       !seenIDs.insert(id).inserted {
                        continue
                    }
                    news.append(article)
                    if news.count >= requestedCount {
                        break
                    }
                }
            }

            let pageInfo = stream?["pageInfo"]
            let nextCursor = pageInfo?["endCursor"]?.stringValue.flatMap { $0.isEmpty ? nil : $0 }
            let hasNextPage = pageInfo?["hasNextPage"]?.boolValue ?? false
            let stalled = nextCursor.map { seenCursors.contains($0) } ?? true

            // Preserve the existing partial-result behavior, but do not retain
            // a failed or stalled pagination result as a successful cache hit.
            if hasNextPage, news.count < requestedCount,
               edges.isEmpty || stalled || pagesFetched >= maxPages {
                cacheable = false
            }
            if edges.isEmpty || !hasNextPage || stalled {
                break
            }
            if let nextCursor {
                seenCursors.insert(nextCursor)
                after = nextCursor
            }
        }

        let result = Self.newsEnvelope(Array(news.prefix(requestedCount)))
        try Task.checkCancellation()
        if cacheable {
            await YFNewsResponseCache.shared.insert(result, for: cacheKey, owner: self)
        }
        return result
    }

    private static func newsEnvelope(_ articles: [YFJSONValue]) -> YFJSONValue {
        .object([
            "data": .object([
                "tickerStream": .object([
                    "stream": .array(articles),
                ]),
            ]),
        ])
    }

    private static func normalizedNewsAsset(_ asset: YFJSONValue?) -> YFJSONValue? {
        guard let asset,
              let type = asset["__typename"]?.stringValue,
              let contentType = ["Story": "STORY", "Video": "VIDEO", "Outlink": "OUTLINK"][type]
        else {
            return nil
        }

        let attributes = asset["contentAttributes"]
        let thumbnail = normalizedNewsThumbnail(attributes?["thumbnail"])

        let canonicalURL: String?
        let clickThroughURL: String?
        let provider: YFJSONValue
        if type == "Outlink" {
            canonicalURL = asset["url"]?.stringValue
            clickThroughURL = canonicalURL
            provider = asset["provider"] ?? .null
        } else {
            canonicalURL = attributes?["canonicalUrl"]?.stringValue
            clickThroughURL = attributes?["clickthroughUrl"]?.stringValue
            provider = attributes?["provider"] ?? .null
        }

        let identifier = asset["id"] ?? .null
        let content: YFJSONValue = .object([
            "id": identifier,
            "contentType": .string(contentType),
            "title": asset["title"] ?? .null,
            "description": preferredNewsValue(asset["description"], attributes?["description"]),
            "summary": attributes?["summary"] ?? .null,
            "pubDate": preferredNewsValue(attributes?["publishTime"], asset["displayTime"]),
            "displayTime": preferredNewsValue(attributes?["displayTime"], asset["displayTime"]),
            "isHosted": attributes?["isHosted"] ?? .null,
            "previewUrl": asset["previewUrl"] ?? .null,
            "thumbnail": thumbnail,
            "provider": provider,
            "canonicalUrl": newsURLObject(canonicalURL),
            "clickThroughUrl": newsURLObject(clickThroughURL),
            "finance": .object([
                "premiumFinance": .object([
                    "isPremiumNews": .bool(asset["isPremiumNews"]?.boolValue ?? false),
                ]),
                "stockTickers": asset["finance"]?["stockTickers"] ?? .array([]),
            ]),
        ])

        return .object([
            "id": identifier,
            "content": content,
        ])
    }

    private static func normalizedNewsThumbnail(_ value: YFJSONValue?) -> YFJSONValue {
        guard let value,
              let url = value["url"]?.stringValue,
              !url.isEmpty
        else {
            return .null
        }

        var resolutions: [YFJSONValue] = [
            .object([
                "url": .string(url),
                "width": value["width"] ?? .null,
                "height": value["height"] ?? .null,
                "tag": .string("original"),
            ]),
        ]

        for resized in value["resized"]?.arrayValue ?? [] {
            resolutions.append(
                .object([
                    "url": resized["url"] ?? .null,
                    "width": resized["width"] ?? .null,
                    "height": resized["height"] ?? .null,
                    "tag": resized["transformLabel"] ?? .null,
                ])
            )
        }

        return .object([
            "originalUrl": .string(url),
            "originalWidth": value["width"] ?? .null,
            "originalHeight": value["height"] ?? .null,
            "resolutions": .array(resolutions),
        ])
    }

    private static func newsURLObject(_ url: String?) -> YFJSONValue {
        guard let url, !url.isEmpty else { return .null }
        return .object(["url": .string(url)])
    }

    private static func preferredNewsValue(_ primary: YFJSONValue?, _ fallback: YFJSONValue?) -> YFJSONValue {
        if let primary, !isNullNewsValue(primary) {
            return primary
        }
        return fallback ?? .null
    }

    private static func isNullNewsValue(_ value: YFJSONValue) -> Bool {
        if case .null = value { return true }
        return false
    }
}
