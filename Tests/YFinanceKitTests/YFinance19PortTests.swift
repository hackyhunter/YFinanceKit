import Foundation
import XCTest
@testable import YFinanceKit

final class YFinance19PortTests: XCTestCase {
    override func tearDown() {
        Port19URLProtocol.handler = nil
        super.tearDown()
    }

    func testCurrentSessionFallbackAlignsThirtyMinuteBars() async throws {
        let client = makeClient()
        Port19URLProtocol.handler = { request in
            let url = try XCTUnwrap(request.url)
            if let bootstrap = Self.bootstrap(url) { return bootstrap }
            XCTAssertTrue(url.path.hasPrefix("/v8/finance/chart/"))
            XCTAssertEqual(URLComponents(url: url, resolvingAgainstBaseURL: false)?
                .queryItems?.first(where: { $0.name == "interval" })?.value, "15m")
            return Self.response(url, body: #"{"chart":{"error":null,"result":[{"meta":{"currency":"INR","symbol":"TEST.NS","exchangeTimezoneName":"Asia/Kolkata","currentTradingPeriod":{"regular":{"start":1704167100,"end":1704189600}}},"timestamp":[1704167100,1704168000,1704168900,1704169800],"indicators":{"quote":[{"open":[10,11,12,13],"high":[11,12,13,14],"low":[9,10,11,12],"close":[11,12,13,14],"volume":[100,200,300,400]}]}}]}}"#)
        }
        let series = try await client.history(symbol: "TEST.NS", range: .fiveDays, interval: .thirtyMinutes, includePrePost: true)
        XCTAssertEqual(series.bars.map { Int($0.date.timeIntervalSince1970) }, [1704167100, 1704168900])
        XCTAssertEqual(series.bars.map(\.volume), [300, 700])
    }

    func testMaxQuarterAnchorUsesFirstMonthAndCrossesYear() {
        var calendar = Calendar(identifier: .gregorian)
        calendar.timeZone = TimeZone(secondsFromGMT: 0)!
        let f = ISO8601DateFormatter()
        let date = f.date(from: "2021-01-15T00:00:00Z")!
        let expected = f.date(from: "2020-11-01T00:00:00Z")!
        XCTAssertEqual(YFinanceClient.quarterBucketStart(for: date, calendar: calendar, anchorMonth: 2), expected)
        XCTAssertEqual(YFinanceClient.quarterBucketStart(for: date, calendar: calendar, anchorMonth: 1),
                       f.date(from: "2021-01-01T00:00:00Z")!)
    }

    func testQuarterAnchorUsesRequestedRangeAndExchangeLocalCurrentMonth() {
        var calendar = Calendar(identifier: .gregorian)
        calendar.timeZone = TimeZone(identifier: "Asia/Tokyo")!
        let f = ISO8601DateFormatter()
        let first = f.date(from: "2020-02-03T00:00:00Z")!
        // Already March in Tokyo, though still February in UTC.
        let now = f.date(from: "2025-02-28T16:00:00Z")!
        XCTAssertEqual(YFinanceClient.quarterAnchorMonth(requestedRange: .yearToDate,
            firstBarDate: first, asOfDate: now, calendar: calendar), 1)
        XCTAssertEqual(YFinanceClient.quarterAnchorMonth(requestedRange: .max,
            firstBarDate: first, asOfDate: now, calendar: calendar), 2)
        XCTAssertEqual(YFinanceClient.quarterAnchorMonth(requestedRange: .oneYear,
            firstBarDate: first, asOfDate: now, calendar: calendar), 3)
        XCTAssertEqual(YFinanceClient.quarterAnchorMonth(requestedRange: nil,
            firstBarDate: first, asOfDate: now, calendar: calendar), 3)
    }

    func testWeeklyLiveBarDoesNotMergeNextMonday() {
        let f = ISO8601DateFormatter()
        let tuesday = f.date(from: "2025-09-02T14:30:00Z")!
        let friday = f.date(from: "2025-09-05T14:30:00Z")!
        let monday = f.date(from: "2025-09-08T14:30:00Z")!
        let tz = TimeZone(identifier: "America/New_York")!
        XCTAssertTrue(YFinanceClient.inSameISOWeek(tuesday, friday, timeZone: tz))
        XCTAssertFalse(YFinanceClient.inSameISOWeek(tuesday, monday, timeZone: tz))
    }

    func testEarningsScrapeRequestsExactLimitAndDoesNotApplyOffsetTwice() async throws {
        let client = makeClient()
        Port19URLProtocol.handler = { request in
            let url = try XCTUnwrap(request.url)
            XCTAssertEqual(url.path, "/calendar/earnings")
            let query = URLComponents(url: url, resolvingAgainstBaseURL: false)?.queryItems
            XCTAssertEqual(query?.first(where: { $0.name == "size" })?.value, "2")
            XCTAssertEqual(query?.first(where: { $0.name == "offset" })?.value, "5")
            return Self.response(url, body: """
                <table><tr><th>Symbol</th><th>Earnings Date</th></tr>
                <tr><td>TEST</td><td>November 1, 2025</td></tr>
                <tr><td>TEST</td><td>August 1, 2025</td></tr></table>
                """, contentType: "text/html")
        }
        let raw = try await client.ticker("TEST").earningsDates(limit: 2, offset: 5)
        let rows = raw["finance"]?["result"]?[0]?["documents"]?[0]?["rows"]?.arrayValue
        XCTAssertEqual(rows?.count, 2)
    }

    func testFailedCalendarRequestDoesNotRelabelCachedSuccessfulResponse() async throws {
        let client = makeClient()
        let calendar = YFCalendars(client: client)
        let calls = TestURLProtocolCounterState()
        Port19URLProtocol.handler = { request in
            let url = try XCTUnwrap(request.url)
            if let bootstrap = Self.bootstrap(url) { return bootstrap }
            XCTAssertEqual(url.path, "/v1/finance/visualization")
            calls.increment()
            if calls.snapshot() == 2 {
                return Self.response(url, body: #"{"finance":{"error":{"code":"Bad Request","description":"failed"}}}"#)
            }
            let name = calls.snapshot() == 1 ? "FIRST" : "SECOND"
            return Self.response(url, body: #"{"finance":{"result":[{"documents":[{"columns":[{"label":"Ticker"}],"rows":[["\#(name)"]]}]}],"error":null}}"#)
        }

        let first = try await calendar.getSplitsCalendar(limit: 2)
        XCTAssertEqual(first[0]?["Ticker"]?.stringValue, "FIRST")
        do {
            _ = try await calendar.getSplitsCalendar(limit: 3)
            XCTFail("Expected provider error")
        } catch YFinanceError.serverError(_, _) {
            // A failed refresh should leave the prior cache entry intact.
        }
        let second = try await calendar.getSplitsCalendar(limit: 3)
        XCTAssertEqual(second[0]?["Ticker"]?.stringValue, "SECOND")
        XCTAssertEqual(calls.snapshot(), 3)
    }

    private func makeClient() -> YFinanceClient {
        let configuration = URLSessionConfiguration.ephemeral
        configuration.protocolClasses = [Port19URLProtocol.self]
        return YFinanceClient(session: URLSession(configuration: configuration))
    }

    private static func bootstrap(_ url: URL) -> (HTTPURLResponse, Data)? {
        if url.host == "fc.yahoo.com" { return response(url, body: "ok", contentType: "text/plain") }
        if url.path == "/v1/test/getcrumb" { return response(url, body: "port19-crumb", contentType: "text/plain") }
        return nil
    }

    private static func response(_ url: URL, body: String, contentType: String = "application/json") -> (HTTPURLResponse, Data) {
        (HTTPURLResponse(url: url, statusCode: 200, httpVersion: "HTTP/1.1",
                         headerFields: ["Content-Type": contentType])!, Data(body.utf8))
    }
}

private final class Port19URLProtocol: URLProtocol {
    private static let state = TestURLProtocolHandlerState()
    static var handler: TestURLProtocolHandlerState.Handler? {
        get { state.snapshot() }
        set { state.set(newValue) }
    }
    override class func canInit(with request: URLRequest) -> Bool { true }
    override class func canonicalRequest(for request: URLRequest) -> URLRequest { request }

    override func startLoading() {
        do {
            let handler = try XCTUnwrap(Self.handler)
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
