import Foundation
import XCTest
@testable import YFinanceKit

final class YFinanceFinancialsTests: XCTestCase {
    override func setUp() {
        super.setUp()
        FinancialsURLProtocol.reset()
    }

    override func tearDown() {
        FinancialsURLProtocol.reset()
        super.tearDown()
    }

    func testFinancialStatementFallsBackToChunksWhenLongRequestIsEmpty() async throws {
        let configuration = URLSessionConfiguration.ephemeral
        configuration.protocolClasses = [FinancialsURLProtocol.self]
        let client = YFinanceClient(session: URLSession(configuration: configuration))

        var fullRequestSeen = false
        var chunkRequests = 0

        FinancialsURLProtocol.handler = { request in
            guard let url = request.url else { throw FinancialsTestError.missingURL }

            if url.host == "fc.yahoo.com" {
                return Self.response(url: url, body: "ok", contentType: "text/plain")
            }
            if url.path == "/v1/test/getcrumb" {
                return Self.response(url: url, body: "fundamentals-crumb", contentType: "text/plain")
            }
            if url.path.contains("/ws/fundamentals-timeseries/") {
                let components = URLComponents(url: url, resolvingAgainstBaseURL: false)
                let types = components?.queryItems?.first(where: { $0.name == "type" })?.value?.split(separator: ",").map(String.init) ?? []
                XCTAssertEqual(
                    components?.queryItems?.first(where: { $0.name == "crumb" })?.value,
                    "fundamentals-crumb"
                )

                if types.count > 60 {
                    fullRequestSeen = true
                    return Self.response(
                        url: url,
                        body: #"{"timeseries":{"result":[],"error":null}}"#
                    )
                }

                chunkRequests += 1
                if types.contains("annualTotalRevenue") {
                    XCTAssertTrue(types.contains("EQNN0_12M"))
                    return Self.response(
                        url: url,
                        body: #"{"timeseries":{"result":[{"annualTotalRevenue":[{"asOfDate":"2025-09-30","periodType":"12M","currencyCode":"USD","reportedValue":{"raw":1000.0}}]},{"annualNetIncome":[{"asOfDate":"2025-09-30","periodType":"12M","currencyCode":"USD","reportedValue":{"raw":125.0}}]},{"EQNN0_12M":[{"asOfDate":"2025-09-30","restatedValue":{"raw":0.49}}]}],"error":null}}"#
                    )
                }

                if types.contains("EQNN0_12M") {
                    return Self.response(
                        url: url,
                        body: #"{"timeseries":{"result":[{"EQNN0_12M":[{"asOfDate":"2025-09-30","restatedValue":{"raw":0.49}}]}],"error":null}}"#
                    )
                }

                // Sparse statements can legitimately have a whole chunk with no values.
                return Self.response(
                    url: url,
                    body: #"{"timeseries":{"result":[],"error":null}}"#
                )
            }

            throw FinancialsTestError.unexpectedURL(url.absoluteString)
        }

        let statement = try await client.financialStatement(
            symbol: "AAPL",
            kind: .income,
            frequency: .yearly
        )

        XCTAssertTrue(fullRequestSeen)
        XCTAssertGreaterThan(chunkRequests, 1)
        XCTAssertEqual(statement.fetchMode, .chunkedFallback)
        XCTAssertEqual(statement.latestValue(for: "TotalRevenue"), 1000.0)
        XCTAssertEqual(statement.latestValue(for: "NetIncome"), 125.0)
        XCTAssertEqual(statement.latestValue(for: "DividendPerShare"), 0.49)
        XCTAssertEqual(statement.periodTable().rowCount, 1)
    }

    func testRateLimitDuringSessionBootstrapDoesNotTriggerChunkFallback() async throws {
        let configuration = URLSessionConfiguration.ephemeral
        configuration.protocolClasses = [FinancialsURLProtocol.self]
        let client = YFinanceClient(session: URLSession(configuration: configuration))
        var fundamentalsRequests = 0

        FinancialsURLProtocol.handler = { request in
            guard let url = request.url else { throw FinancialsTestError.missingURL }
            if url.host == "fc.yahoo.com" {
                return Self.response(url: url, body: "ok", contentType: "text/plain")
            }
            if url.path == "/v1/test/getcrumb" {
                return Self.response(
                    url: url,
                    status: 429,
                    body: "Edge: Too Many Requests",
                    contentType: "text/plain"
                )
            }
            if url.path.contains("/ws/fundamentals-timeseries/") {
                fundamentalsRequests += 1
                return Self.response(url: url, body: #"{"timeseries":{"result":[],"error":null}}"#)
            }
            throw FinancialsTestError.unexpectedURL(url.absoluteString)
        }

        do {
            _ = try await client.financialStatement(
                symbol: "AAPL",
                kind: .income,
                frequency: .yearly
            )
            XCTFail("Expected rate-limit error")
        } catch YFinanceError.httpStatus(let status) {
            XCTAssertEqual(status, 429)
        } catch {
            XCTFail("Unexpected error: \(error)")
        }

        XCTAssertEqual(fundamentalsRequests, 0, "A rate-limited Yahoo session must not fan out into fundamentals chunks")
    }

    func testDividendPerShareV2IsRequestedAndOnlyFillsMissingLegacyMetric() async throws {
        let configuration = URLSessionConfiguration.ephemeral
        configuration.protocolClasses = [FinancialsURLProtocol.self]
        let client = YFinanceClient(session: URLSession(configuration: configuration))
        let count = TestURLProtocolCounterState()

        FinancialsURLProtocol.handler = { request in
            guard let url = request.url else { throw FinancialsTestError.missingURL }
            if url.host == "fc.yahoo.com" {
                return Self.response(url: url, body: "ok", contentType: "text/plain")
            }
            if url.path == "/v1/test/getcrumb" {
                return Self.response(url: url, body: "fundamentals-crumb", contentType: "text/plain")
            }
            guard url.path.contains("/ws/fundamentals-timeseries/") else {
                throw FinancialsTestError.unexpectedURL(url.absoluteString)
            }
            count.increment()
            let types = URLComponents(url: url, resolvingAgainstBaseURL: false)?
                .queryItems?.first(where: { $0.name == "type" })?.value?.split(separator: ",") ?? []
            if url.lastPathComponent == "LEGACY" {
                XCTAssertTrue(types.contains("EQNN0_3M"))
                return Self.response(url: url, body: #"{"timeseries":{"result":[{"quarterlyDividendPerShare":[{"asOfDate":"2025-03-31","reportedValue":{"raw":0.45}}]},{"EQNN0_3M":[{"asOfDate":"2025-03-31","restatedValue":{"raw":0.49}},{"asOfDate":"2024-12-31","restatedValue":{"raw":0.43}}]}],"error":null}}"#)
            }
            XCTAssertTrue(types.contains("annualDividendPerShare"))
            XCTAssertTrue(types.contains("EQNN0_12M"))
            return Self.response(url: url, body: #"{"timeseries":{"result":[{"annualDividendPerShare":[]},{"EQNN0_12M":[{"asOfDate":"2025-03-31","restatedValue":{"raw":0.49}},{"asOfDate":"2024-03-31","restatedValue":{"raw":0.43}}]}],"error":null}}"#)
        }

        let fallback = try await client.financialStatement(symbol: "FALLBACK", kind: .income)
        XCTAssertEqual(fallback.latestValue(for: "DividendPerShare"), 0.49)
        XCTAssertEqual(fallback.value(for: "DividendPerShare", asOfDate: "2024-03-31"), 0.43)
        XCTAssertEqual(fallback.fetchMode, .singleRequest)

        let legacy = try await client.financialStatement(symbol: "LEGACY", kind: .income, frequency: .quarterly)
        XCTAssertEqual(legacy.latestValue(for: "DividendPerShare"), 0.45)
        XCTAssertEqual(legacy.dates, ["2025-03-31"])
        XCTAssertEqual(count.snapshot(), 2, "No extra round trips for modern keys")
    }

    func testFundamentalsEnvelopeRejectsNullAndMalformedResult() throws {
        let validEmpty: YFJSONValue = .object(["timeseries": .object([
            "result": .array([]), "error": .null
        ])])
        XCTAssertEqual(try YFinanceClient.fundamentalsResult(from: validEmpty), [])
        let invalidPayloads: [YFJSONValue] = [
            .null,
            .object([:]),
            .object(["timeseries": .object(["result": .null])]),
            .object(["timeseries": .object(["result": .object([:])])]),
            .object(["timeseries": .object(["result": .array([.null])])])
        ]
        for invalid in invalidPayloads {
            XCTAssertThrowsError(try YFinanceClient.fundamentalsResult(from: invalid))
        }
        let failure: YFJSONValue = .object(["timeseries": .object([
            "result": .array([.object([:])]),
            "error": .object(["code": .string("Unavailable"), "description": .string("Unavailable")])
        ])])
        XCTAssertThrowsError(try YFinanceClient.fundamentalsResult(from: failure))
    }

    func testChunkFailureCannotReturnPreviousChunkAsCompleteStatement() async throws {
        let configuration = URLSessionConfiguration.ephemeral
        configuration.protocolClasses = [FinancialsURLProtocol.self]
        let client = YFinanceClient(session: URLSession(configuration: configuration))
        let count = TestURLProtocolCounterState()

        FinancialsURLProtocol.handler = { request in
            let url = try XCTUnwrap(request.url)
            if url.host == "fc.yahoo.com" {
                return Self.response(url: url, body: "ok", contentType: "text/plain")
            }
            if url.path == "/v1/test/getcrumb" {
                return Self.response(url: url, body: "fundamentals-crumb", contentType: "text/plain")
            }
            guard url.path.contains("/ws/fundamentals-timeseries/") else {
                throw FinancialsTestError.unexpectedURL(url.absoluteString)
            }
            count.increment()
            switch count.snapshot() {
            case 1:
                return Self.response(url: url, body: #"{"timeseries":{"result":null,"error":null}}"#)
            case 2:
                return Self.response(url: url, body: #"{"timeseries":{"result":[{"annualNetIncome":[{"asOfDate":"2025-09-30","reportedValue":{"raw":125.0}}]}],"error":null}}"#)
            default:
                return Self.response(url: url, body: #"{"timeseries":{"result":null,"error":null}}"#)
            }
        }

        do {
            _ = try await client.financialStatement(symbol: "PARTIAL", kind: .income)
            XCTFail("A failed chunk cannot produce a successful partial statement")
        } catch YFinanceError.missingData(_) {
            XCTAssertEqual(count.snapshot(), 3)
        }
    }

    func testMetadataOnlyStatementIsNotSuccessful() async throws {
        let configuration = URLSessionConfiguration.ephemeral
        configuration.protocolClasses = [FinancialsURLProtocol.self]
        let client = YFinanceClient(session: URLSession(configuration: configuration))
        FinancialsURLProtocol.handler = { request in
            let url = try XCTUnwrap(request.url)
            if url.host == "fc.yahoo.com" {
                return Self.response(url: url, body: "ok", contentType: "text/plain")
            }
            if url.path == "/v1/test/getcrumb" {
                return Self.response(url: url, body: "fundamentals-crumb", contentType: "text/plain")
            }
            guard url.path.contains("/ws/fundamentals-timeseries/") else {
                throw FinancialsTestError.unexpectedURL(url.absoluteString)
            }
            return Self.response(url: url, body: #"{"timeseries":{"result":[{"meta":{"type":["annualTotalRevenue"]}}],"error":null}}"#)
        }
        do {
            _ = try await client.financialStatement(symbol: "EMPTY", kind: .income)
            XCTFail("Metadata-only response must not be accepted as a verified statement")
        } catch YFinanceError.missingData(_) {
            // Valid envelope, but no usable statement data.
        }
    }

    func testTrailingBalanceSheetIsRejected() async throws {
        let client = YFinanceClient()
        do {
            _ = try await client.financialStatement(
                symbol: "AAPL",
                kind: .balanceSheet,
                frequency: .trailing
            )
            XCTFail("Expected invalid request")
        } catch YFinanceError.invalidRequest(_) {
            // expected
        } catch {
            XCTFail("Unexpected error: \(error)")
        }
    }

    private static func response(
        url: URL,
        status: Int = 200,
        body: String,
        contentType: String = "application/json"
    ) -> (HTTPURLResponse, Data) {
        let response = HTTPURLResponse(
            url: url,
            statusCode: status,
            httpVersion: "HTTP/1.1",
            headerFields: ["Content-Type": contentType]
        )!
        return (response, Data(body.utf8))
    }
}

private enum FinancialsTestError: Error {
    case missingURL
    case unexpectedURL(String)
}

private final class FinancialsURLProtocol: URLProtocol {
    private static let handlerState = TestURLProtocolHandlerState()

    static var handler: ((URLRequest) throws -> (HTTPURLResponse, Data))? {
        get { handlerState.snapshot() }
        set { handlerState.set(newValue) }
    }

    static func reset() { handler = nil }

    override class func canInit(with request: URLRequest) -> Bool { true }
    override class func canonicalRequest(for request: URLRequest) -> URLRequest { request }

    override func startLoading() {
        guard let handler = Self.handler else {
            client?.urlProtocol(self, didFailWithError: NSError(domain: "FinancialsURLProtocol", code: 1))
            return
        }
        do {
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
