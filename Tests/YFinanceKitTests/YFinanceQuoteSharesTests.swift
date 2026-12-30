import Foundation
import XCTest
@testable import YFinanceKit

final class YFinanceQuoteSharesTests: XCTestCase {
    override func setUp() {
        super.setUp()
        QuoteSharesURLProtocol.reset()
    }

    override func tearDown() {
        QuoteSharesURLProtocol.reset()
        super.tearDown()
    }

    func testSharesFullThrowsProviderErrorsFromBothEnvelopes() async throws {
        let payloads = [
            (#"{"finance":{"result":null,"error":{"code":"Not Found","description":"HTTP 404 Not Found"}}}"#, "Not Found"),
            (#"{"timeseries":{"result":null,"error":{"code":"Service Unavailable"}}}"#, "Service Unavailable"),
            (#"{"finance":{"result":null,"error":{"code":404}}}"#, "404"),
            (#"{"timeseries":{"result":[],"error":{"code":false}}}"#, "unknown"),
        ]
        for (payload, expectedCode) in payloads {
            let ticker = makeClient().ticker("BRK-B")
            QuoteSharesURLProtocol.handler = { request in
                guard let url = request.url else { throw QuoteSharesTestError.unexpectedRequest }
                if let auth = Self.authResponse(url) { return auth }
                guard url.path.contains("/fundamentals-timeseries/"),
                      URLComponents(url: url, resolvingAgainstBaseURL: false)?.queryItems?
                        .first(where: { $0.name == "type" })?.value == "shares_out"
                else { throw QuoteSharesTestError.unexpectedRequest }
                return Self.response(url, body: payload)
            }
            do {
                _ = try await ticker.getSharesFull(start: Date(timeIntervalSince1970: 1_700_000_000))
                XCTFail("Provider error must not be returned as share count data")
            } catch YFinanceError.serverError(let code, let description) {
                XCTAssertEqual(code, expectedCode)
                // The transport already reports conventional finance errors.
                // The shares-specific parser handles timeseries/type-shifted ones.
                XCTAssertEqual(description, expectedCode == "Not Found"
                               ? "HTTP 404 Not Found" : "Yahoo web request for share count failed")
            } catch {
                XCTFail("Expected structured Yahoo error, got \(error)")
            }
        }
    }

    func testSharesFullPreservesSuccessShapeAndRejectsMissingTimeseries() async throws {
        let ticker = makeClient().ticker("AAPL")
        let success = #"{"timeseries":{"result":[{"shares_out":[123]}],"error":null}}"#
        QuoteSharesURLProtocol.handler = { request in
            guard let url = request.url else { throw QuoteSharesTestError.unexpectedRequest }
            if let auth = Self.authResponse(url) { return auth }
            return Self.response(url, body: success)
        }
        let result = try await ticker.getSharesFull(start: Date(timeIntervalSince1970: 1_700_000_000))
        XCTAssertEqual(result, try YFJSONValue.decode(data: Data(success.utf8)))

        QuoteSharesURLProtocol.handler = { request in
            guard let url = request.url else { throw QuoteSharesTestError.unexpectedRequest }
            if let auth = Self.authResponse(url) { return auth }
            return Self.response(url, body: #"{"finance":{"result":null,"error":null}}"#)
        }
        do {
            _ = try await ticker.getSharesFull(start: Date(timeIntervalSince1970: 1_700_000_001))
            XCTFail("Missing timeseries must not be returned as share count data")
        } catch YFinanceError.missingData(_) {
            // Expected: no provider error code, but no result either.
        }
    }

    func testBulkQuoteRowsChunkAt500PreserveOrderMissingAndRawFields() async throws {
        let client = makeClient()
        let symbols = (0..<500).map { "T\($0)" } + ["BAD", "T0", "LAST"]
        QuoteSharesURLProtocol.handler = { request in
            guard let url = request.url else { throw QuoteSharesTestError.unexpectedRequest }
            if let auth = Self.authResponse(url) { return auth }
            XCTAssertEqual(request.value(forHTTPHeaderField: "Cache-Control"), "no-cache")
            let requested = try Self.requestedSymbols(url)
            QuoteSharesURLProtocol.incrementRequestCount()
            if QuoteSharesURLProtocol.requestCount == 1 {
                XCTAssertEqual(requested.count, 500)
            } else {
                XCTAssertEqual(requested, ["BAD", "LAST"])
            }
            let quotes: [[String: Any]] = requested.reversed().filter { $0 != "BAD" }.map {
                ["symbol": $0, "marketCap": 42, "customYahooField": "kept"]
            }
            let data = try JSONSerialization.data(withJSONObject: ["quoteResponse": ["result": quotes]])
            return Self.response(url, body: String(decoding: data, as: UTF8.self))
        }
        let rows = try await client.tickers(symbols).get_quotes()
        XCTAssertEqual(rows.map(\.symbol), symbols)
        XCTAssertEqual(rows[0].quote?["customYahooField"], .string("kept"))
        XCTAssertEqual(rows[500].symbol, "BAD")
        XCTAssertNil(rows[500].quote)
        XCTAssertEqual(rows[501].quote?["symbol"], .string("T0"))
        XCTAssertEqual(rows[502].quote?["marketCap"], .number(42))
        XCTAssertEqual(QuoteSharesURLProtocol.requestCount, 2)
    }

    func testBulkQuoteRejectsMissingResultAndProviderError() async throws {
        let client = makeClient()
        let payloads = [
            #"{"quoteResponse":{"result":null,"error":{"code":"Service Unavailable"}}}"#,
            #"{"quoteResponse":{"result":null,"error":null}}"#,
            #"{"quoteResponse":{"result":[{}],"error":null}}"#,
        ]
        for (index, payload) in payloads.enumerated() {
            QuoteSharesURLProtocol.handler = { request in
                guard let url = request.url else { throw QuoteSharesTestError.unexpectedRequest }
                if let auth = Self.authResponse(url) { return auth }
                _ = try Self.requestedSymbols(url)
                return Self.response(url, body: payload)
            }
            do {
                _ = try await client.tickers(["T\(index)"]).quotes()
                XCTFail("Failure must not become a nil quote row")
            } catch YFinanceError.serverError(let code, _) {
                XCTAssertEqual(index, 0)
                XCTAssertEqual(code, "Service Unavailable")
            } catch YFinanceError.missingData(_) {
                XCTAssertGreaterThan(index, 0)
            }
        }
    }

    func testBulkQuoteBoundedURLAndEmptyInputs() async throws {
        let client = makeClient()
        let rows = try await client.tickers(["  ", ""]).quotes()
        XCTAssertTrue(rows.isEmpty)
        XCTAssertEqual(QuoteSharesURLProtocol.requestCount, 0)
        let longSymbols = (0..<501).map { "\($0)\(String(repeating: "A", count: 30))" }
        let batches = try YFinanceClient.batchedQuoteSymbols(longSymbols)
        XCTAssertGreaterThan(batches.count, 2)
        XCTAssertEqual(batches.flatMap { $0 }, longSymbols)
        XCTAssertTrue(batches.allSatisfy { $0.count <= 500 && $0.joined(separator: ",").utf8.count <= 6000 })
        XCTAssertThrowsError(try YFinanceClient.batchedQuoteSymbols(["AAPL,MSFT"]))
        XCTAssertThrowsError(try YFinanceClient.batchedQuoteSymbols([String(repeating: "A", count: 6001)]))
    }

    func testBulkQuoteStopsRemainingBatchesOnBackpressure() async throws {
        let client = makeClient()
        QuoteSharesURLProtocol.handler = { request in
            guard let url = request.url else { throw QuoteSharesTestError.unexpectedRequest }
            if let auth = Self.authResponse(url) { return auth }
            _ = try Self.requestedSymbols(url)
            QuoteSharesURLProtocol.incrementRequestCount()
            if QuoteSharesURLProtocol.requestCount == 1 {
                return Self.response(url, body: #"{"quoteResponse":{"result":[],"error":null}}"#)
            }
            return Self.response(url, body: "rate limited", status: 429)
        }
        do {
            _ = try await client.tickers((0..<1001).map { "T\($0)" }).quotes()
            XCTFail("Backpressure must throw instead of returning misleading missing rows")
        } catch let error as YFinanceError {
            XCTAssertEqual(error.failureKind, .rateLimited)
        }
        XCTAssertEqual(QuoteSharesURLProtocol.requestCount, 2)
    }

    private func makeClient() -> YFinanceClient {
        let config = URLSessionConfiguration.ephemeral
        config.protocolClasses = [QuoteSharesURLProtocol.self]
        return YFinanceClient(session: URLSession(configuration: config))
    }

    private static func requestedSymbols(_ url: URL) throws -> [String] {
        guard url.host == "query1.finance.yahoo.com", url.path == "/v7/finance/quote",
              let query = URLComponents(url: url, resolvingAgainstBaseURL: false)?.queryItems,
              query.first(where: { $0.name == "formatted" })?.value == "false",
              query.first(where: { $0.name == "lang" })?.value?.isEmpty == false,
              query.first(where: { $0.name == "region" })?.value?.isEmpty == false,
              let joined = query.first(where: { $0.name == "symbols" })?.value
        else { throw QuoteSharesTestError.unexpectedRequest }
        return joined.components(separatedBy: ",")
    }

    private static func authResponse(_ url: URL) -> (HTTPURLResponse, Data)? {
        if url.host == "fc.yahoo.com" { return response(url, body: "ok", contentType: "text/plain") }
        if url.path == "/v1/test/getcrumb" { return response(url, body: "test-crumb", contentType: "text/plain") }
        return nil
    }

    private static func response(
        _ url: URL, body: String, status: Int = 200, contentType: String = "application/json"
    ) -> (HTTPURLResponse, Data) {
        (HTTPURLResponse(url: url, statusCode: status, httpVersion: "HTTP/1.1",
                         headerFields: ["Content-Type": contentType])!, Data(body.utf8))
    }
}

private enum QuoteSharesTestError: Error { case unexpectedRequest }

private final class QuoteSharesURLProtocol: URLProtocol {
    private static let handlerState = TestURLProtocolHandlerState()
    private static let counter = TestURLProtocolCounterState()
    static var handler: ((URLRequest) throws -> (HTTPURLResponse, Data))? {
        get { handlerState.snapshot() }
        set { handlerState.set(newValue) }
    }
    static var requestCount: Int { counter.snapshot() }
    static func incrementRequestCount() { counter.increment() }
    static func reset() { handler = nil; counter.reset() }

    override class func canInit(with request: URLRequest) -> Bool { true }
    override class func canonicalRequest(for request: URLRequest) -> URLRequest { request }
    override func startLoading() {
        do {
            guard let handler = Self.handler else { throw QuoteSharesTestError.unexpectedRequest }
            let (response, data) = try handler(request)
            client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
            client?.urlProtocol(self, didLoad: data)
            client?.urlProtocolDidFinishLoading(self)
        } catch {
            client?.urlProtocol(self, didFailWithError: error)
        }
    }
    override func stopLoading() {}
}
