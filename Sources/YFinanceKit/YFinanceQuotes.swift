import Foundation

/// One row of a fresh bulk-quote request, keyed by the requested Yahoo symbol.
/// An omitted ticker has a nil quote rather than fabricated price fields.
public struct YFBatchedQuoteRow: Sendable {
    public let symbol: String
    public let quote: YFJSONValue?
}

extension YFinanceClient {
    /// Fetch raw fields from Yahoo's v7 quote endpoint in sequential, bounded
    /// requests. Unlike `quote(symbols:)`, the rows follow the request order,
    /// include omitted symbols and retain even fields outside the typed quote.
    /// This is deliberately strict: a failed request throws rather than making
    /// a provider outage look like a collection of unknown tickers.
    public func quoteRows(symbols: [String]) async throws -> [YFBatchedQuoteRow] {
        let requested = symbols
            .map { $0.trimmingCharacters(in: .whitespacesAndNewlines).uppercased() }
            .filter { !$0.isEmpty }
        let batches = try Self.batchedQuoteSymbols(requested)
        let locale = await YFConfigStore.shared.locale
        var quotes: [String: YFJSONValue] = [:]
        for batch in batches {
            try Task.checkCancellation()
            let response = try await rawGet(
                host: .query1,
                path: "/v7/finance/quote",
                queryItems: [
                    URLQueryItem(name: "symbols", value: batch.joined(separator: ",")),
                    URLQueryItem(name: "formatted", value: "false"),
                    URLQueryItem(name: "lang", value: locale.lang),
                    URLQueryItem(name: "region", value: locale.region),
                ],
                requiresCrumb: true,
                headers: ["Cache-Control": "no-cache", "Pragma": "no-cache"]
            )
            if let error = response["quoteResponse"]?["error"], error != .null {
                let code = error["code"]
                throw YFinanceError.serverError(
                    code: code?.stringValue ?? code?.intValue.map { String($0) } ?? "unknown",
                    description: "Yahoo bulk quote request failed"
                )
            }
            guard let results = response["quoteResponse"]?["result"]?.arrayValue else {
                throw YFinanceError.missingData("Yahoo bulk quote result")
            }
            let batchSymbols = Set(batch)
            for quote in results {
                guard let rawSymbol = quote["symbol"]?.stringValue,
                      !rawSymbol.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty else {
                    throw YFinanceError.missingData("Yahoo bulk quote symbol")
                }
                let symbol = rawSymbol.trimmingCharacters(in: .whitespacesAndNewlines).uppercased()
                if batchSymbols.contains(symbol), quotes[symbol] == nil {
                    quotes[symbol] = quote
                }
            }
        }
        try Task.checkCancellation()
        return requested.map { YFBatchedQuoteRow(symbol: $0, quote: quotes[$0]) }
    }

    /// Upstream caps a batch at 500 symbols. Also bound conservative
    /// percent-encoded symbol bytes, leaving ample URL space for other query
    /// parameters and the crumb. Duplicate requests share one wire lookup.
    static func batchedQuoteSymbols(_ symbols: [String]) throws -> [[String]] {
        let allowed = CharacterSet(charactersIn: "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~")
        let byteLimit = 6_000
        var seen: Set<String> = []
        var batches: [[String]] = []
        var batch: [String] = []
        var bytes = 0
        for symbol in symbols where seen.insert(symbol).inserted {
            guard !symbol.contains(","),
                  let encoded = symbol.addingPercentEncoding(withAllowedCharacters: allowed),
                  encoded.utf8.count <= byteLimit else {
                throw YFinanceError.invalidRequest("Invalid symbol for a batched quote")
            }
            let size = encoded.utf8.count
            // A comma may be escaped on the wire; count up to three bytes.
            if batch.count == 500 || (!batch.isEmpty && bytes + 3 + size > byteLimit) {
                batches.append(batch)
                batch = []
                bytes = 0
            }
            bytes += (batch.isEmpty ? 0 : 3) + size
            batch.append(symbol)
        }
        if !batch.isEmpty {
            batches.append(batch)
        }
        return batches
    }
}
