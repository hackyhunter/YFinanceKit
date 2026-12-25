import Foundation
import XCTest
@testable import YFinanceKit

final class YFinanceBulkRequestsTests: XCTestCase {
    func testBulkSchedulerBoundsConcurrencyAndRetainsSuccessfulSiblings() async throws {
        let monitor = BulkRequestMonitor()
        let symbols = (0..<16).map(String.init) + ["3"]
        let result = try await YFBulkRequests.bestEffort(
            symbols: symbols, endpoint: "test-bulk", maxConcurrentRequests: 3
        ) { symbol in
            await monitor.start()
            do {
                try await Task.sleep(nanoseconds: 5_000_000)
                await monitor.finish()
            } catch {
                await monitor.finish()
                throw error
            }
            if symbol == "7" { throw YFinanceError.httpStatus(404) }
            return symbol
        }
        let (maximum, started) = await monitor.snapshot()
        XCTAssertLessThanOrEqual(maximum, 3)
        XCTAssertEqual(started, 16)
        XCTAssertEqual(result.values.count, 15)
        XCTAssertEqual(result.failures["7"]?.kind, .notFound)
        XCTAssertFalse(result.isComplete)
    }

    func testStrictBulkPreservesExistingThrowContract() async throws {
        do {
            let _: [String: String] = try await YFBulkRequests.strictValues(
                symbols: ["GOOD", "MISSING"], maxConcurrentRequests: 1
            ) { symbol in
                if symbol == "MISSING" { throw YFinanceError.httpStatus(404) }
                return symbol
            }
            XCTFail("The existing strict API must throw on any failed symbol")
        } catch let error as YFinanceError {
            XCTAssertEqual(error.httpStatusCode, 404)
        }
    }

    func testHistoryResultExposesPartialResultsThroughPublicAPI() async throws {
        let config = URLSessionConfiguration.ephemeral
        config.protocolClasses = [BulkRequestURLProtocol.self]
        let client = YFinanceClient(session: URLSession(configuration: config))
        BulkRequestURLProtocol.handler = { request in
            guard let url = request.url else { throw YFinanceError.missingData("Missing test URL") }
            if url.host == "fc.yahoo.com" {
                return Self.response(url, status: 200, body: "ok")
            }
            if url.path == "/v1/test/getcrumb" {
                return Self.response(url, status: 200, body: "bulk-crumb")
            }
            if url.path == "/v8/finance/chart/MISSING" {
                return Self.response(url, status: 404, body: "{}")
            }
            if url.path == "/v8/finance/chart/AAPL" {
                return Self.response(url, status: 200, body:
                    #"{"chart":{"result":[{"meta":{"symbol":"AAPL","currency":"USD","exchangeTimezoneName":"UTC"},"timestamp":[1786996800],"indicators":{"quote":[{"open":[10],"high":[11],"low":[9],"close":[10],"volume":[100]}]}}],"error":null}}"#
                )
            }
            throw YFinanceError.invalidRequest("Unexpected test URL")
        }
        defer { BulkRequestURLProtocol.handler = nil }

        let tickers = YFTickers(["AAPL", "MISSING"], client: client)
        let result = try await tickers.historyResult(autoAdjust: false, maxConcurrentRequests: 2)
        XCTAssertEqual(result.succeededSymbols, ["AAPL"])
        XCTAssertEqual(result.values["AAPL"]?.bars.first?.close, 10)
        XCTAssertEqual(result.failedSymbols, ["MISSING"])
        XCTAssertEqual(result.failures["MISSING"]?.kind, .notFound)
    }

    private static func response(_ url: URL, status: Int, body: String) -> (HTTPURLResponse, Data) {
        (HTTPURLResponse(url: url, statusCode: status, httpVersion: "HTTP/1.1", headerFields: nil)!, Data(body.utf8))
    }
}

private actor BulkRequestMonitor {
    private var active = 0
    private var maximum = 0
    private var started = 0
    func start() {
        active += 1
        started += 1
        maximum = max(maximum, active)
    }
    func finish() { active -= 1 }
    func snapshot() -> (Int, Int) { (maximum, started) }
}

private final class BulkRequestURLProtocol: URLProtocol {
    private static let handlerState = TestURLProtocolHandlerState()
    static var handler: TestURLProtocolHandlerState.Handler? {
        get { handlerState.snapshot() }
        set { handlerState.set(newValue) }
    }

    override class func canInit(with request: URLRequest) -> Bool { true }
    override class func canonicalRequest(for request: URLRequest) -> URLRequest { request }

    override func startLoading() {
        do {
            guard let handler = Self.handler else { throw YFinanceError.missingData("Missing test handler") }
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
