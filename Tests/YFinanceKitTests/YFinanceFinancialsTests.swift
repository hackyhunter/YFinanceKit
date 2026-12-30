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

    func testDividendPerShareV2PreservesLegacyAndRejectsOlderV2OnlyDates() async throws {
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

    func testBalanceSheetV2RecoversNewQuarterWithoutReplacingLegacyValues() async throws {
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
            let types = Self.statementTypes(url: url)
            XCTAssertTrue(types.contains("quarterlyTotalAssets"))
            XCTAssertTrue(types.contains("EQYZU_3M"))
            XCTAssertFalse(types.contains("EQ7Q1_3M"))
            return Self.response(url: url, body: #"{"timeseries":{"result":[{"quarterlyTotalAssets":[{"asOfDate":"2025-05-31","reportedValue":{"raw":70}},{"asOfDate":"2025-08-31","reportedValue":{"raw":75}}]},{"quarterlyCurrentAssets":[{"asOfDate":"2025-08-31","reportedValue":{"raw":28}}]},{"EQYZU_3M":[{"asOfDate":"2025-02-28","restatedValue":{"raw":68}},{"asOfDate":"2025-05-31","restatedValue":{"raw":71}},{"asOfDate":"2025-08-31","restatedValue":{"raw":76}},{"asOfDate":"2025-11-30","currencyCode":"USD","periodType":"3M","restatedValue":{"raw":80}}]}],"error":null}}"#)
        }

        let statement = try await client.financialStatement(symbol: "MU", kind: .balanceSheet, frequency: .quarterly)
        XCTAssertEqual(statement.fetchMode, .singleRequest)
        XCTAssertEqual(statement.dates, ["2025-11-30", "2025-08-31", "2025-05-31"])
        XCTAssertEqual(statement.latestValue(for: "TotalAssets"), 80)
        XCTAssertEqual(statement.value(for: "TotalAssets", asOfDate: "2025-08-31"), 75)
        XCTAssertEqual(statement.value(for: "TotalAssets", asOfDate: "2025-05-31"), 70)
        XCTAssertEqual(statement.points(for: "TotalAssets").first?.currencyCode, "USD")
        XCTAssertEqual(statement.points(for: "TotalAssets").first?.periodType, "3M")
        XCTAssertNil(statement.value(for: "CurrentAssets", asOfDate: "2025-11-30"))
        XCTAssertEqual(statement.periodTable().rowCount, 3)
        XCTAssertEqual(count.snapshot(), 1)
    }

    func testBalanceSheetAnnualV2FillsCompletelyMissingMetric() async throws {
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
            let types = Self.statementTypes(url: url)
            XCTAssertTrue(types.contains("annualTotalAssets"))
            XCTAssertTrue(types.contains("EQYZU_12M"))
            return Self.response(url: url, body: #"{"timeseries":{"result":[{"annualCurrentAssets":[{"asOfDate":"2025-08-31","reportedValue":{"raw":28}}]},{"annualTotalAssets":[]},{"EQYZU_12M":[{"asOfDate":"2024-08-31","restatedValue":{"raw":71}},{"asOfDate":"2025-08-31","restatedValue":{"raw":76}}]}],"error":null}}"#)
        }

        let statement = try await client.financialStatement(symbol: "MU", kind: .balanceSheet)
        XCTAssertEqual(statement.dates, ["2025-08-31", "2024-08-31"])
        XCTAssertEqual(statement.latestValue(for: "TotalAssets"), 76)
        XCTAssertEqual(statement.value(for: "TotalAssets", asOfDate: "2024-08-31"), 71)
        XCTAssertEqual(statement.latestValue(for: "CurrentAssets"), 28)
    }

    func testCashFlowV2RecoversMissingPeriodsAndPreservesZeroOnChunkedPath() async throws {
        let configuration = URLSessionConfiguration.ephemeral
        configuration.protocolClasses = [FinancialsURLProtocol.self]
        let client = YFinanceClient(session: URLSession(configuration: configuration))
        let v2Requests = TestURLProtocolCounterState()
        let chunkRequests = TestURLProtocolCounterState()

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
            let types = Self.statementTypes(url: url)
            XCTAssertFalse(types.contains("EQYZU_3M"))
            if types.count > 60 {
                XCTAssertTrue(types.contains("EQ7Q1_3M"))
                return Self.response(url: url, body: #"{"timeseries":{"result":[],"error":null}}"#)
            }
            chunkRequests.increment()
            var results: [String] = []
            if types.contains("quarterlyOperatingCashFlow") {
                results.append(#"{"quarterlyOperatingCashFlow":[{"asOfDate":"2025-02-28","reportedValue":{"raw":0}},{"asOfDate":"2025-05-31","reportedValue":{"raw":null}},{"asOfDate":"2025-08-31","reportedValue":{"raw":41}}]}"#)
            }
            if types.contains("quarterlyFreeCashFlow") {
                results.append(#"{"quarterlyFreeCashFlow":[{"asOfDate":"2025-08-31","reportedValue":{"raw":18}}]}"#)
            }
            if types.contains("EQ7Q1_3M") {
                v2Requests.increment()
                results.append(#"{"EQ7Q1_3M":[{"asOfDate":"2024-11-30","restatedValue":{"raw":19}},{"asOfDate":"2025-02-28","restatedValue":{"raw":25}},{"asOfDate":"2025-05-31","restatedValue":{"raw":31}},{"asOfDate":"2025-08-31","restatedValue":{"raw":42}},{"asOfDate":"2025-11-30","restatedValue":{"raw":50}}]}"#)
            }
            return Self.response(url: url, body: "{\"timeseries\":{\"result\":[\(results.joined(separator: ","))],\"error\":null}}")
        }

        let statement = try await client.financialStatement(symbol: "MU", kind: .cashFlow, frequency: .quarterly)
        XCTAssertEqual(statement.fetchMode, .chunkedFallback)
        XCTAssertGreaterThan(chunkRequests.snapshot(), 1)
        XCTAssertEqual(v2Requests.snapshot(), 1, "Only one chunk should request the modern key")
        XCTAssertEqual(statement.dates, ["2025-11-30", "2025-08-31", "2025-05-31", "2025-02-28"])
        XCTAssertEqual(statement.value(for: "OperatingCashFlow", asOfDate: "2025-02-28"), 0)
        XCTAssertEqual(statement.value(for: "OperatingCashFlow", asOfDate: "2025-05-31"), 31)
        XCTAssertEqual(statement.value(for: "OperatingCashFlow", asOfDate: "2025-08-31"), 41)
        XCTAssertEqual(statement.latestValue(for: "OperatingCashFlow"), 50)
        XCTAssertNil(statement.value(for: "OperatingCashFlow", asOfDate: "2024-11-30"))
        XCTAssertNil(statement.value(for: "FreeCashFlow", asOfDate: "2025-11-30"))
    }

    func testCashFlowTrailingV2FillsCompletelyMissingMetric() async throws {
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
            let types = Self.statementTypes(url: url)
            XCTAssertTrue(types.contains("trailingOperatingCashFlow"))
            XCTAssertTrue(types.contains("EQ7Q1_TTM"))
            return Self.response(url: url, body: #"{"timeseries":{"result":[{"trailingFreeCashFlow":[{"asOfDate":"2025-08-31","reportedValue":{"raw":18}}]},{"trailingOperatingCashFlow":[]},{"EQ7Q1_TTM":[{"asOfDate":"2025-05-31","restatedValue":{"raw":31}},{"asOfDate":"2025-08-31","restatedValue":{"raw":42}}]}],"error":null}}"#)
        }

        let statement = try await client.financialStatement(symbol: "MU", kind: .cashFlow, frequency: .trailing)
        XCTAssertEqual(statement.dates, ["2025-08-31", "2025-05-31"])
        XCTAssertEqual(statement.latestValue(for: "OperatingCashFlow"), 42)
        XCTAssertEqual(statement.value(for: "OperatingCashFlow", asOfDate: "2025-05-31"), 31)
    }

    func testIncomeV2FillsOtherLegacyRowDatesWithoutAddingOlderColumns() async throws {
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
            let types = Self.statementTypes(url: url)
            XCTAssertTrue(types.contains("EQNN0_3M"))
            XCTAssertTrue(types.contains("EQ4P8_3M"))
            return Self.response(url: url, body: #"{"timeseries":{"result":[{"quarterlyDividendPerShare":[{"asOfDate":"2025-06-30","reportedValue":{"raw":0}},{"asOfDate":"2025-12-31","reportedValue":{"raw":0.45}}]},{"quarterlyNetIncome":[{"asOfDate":"2025-09-30","reportedValue":{"raw":12}}]},{"EQNN0_3M":[{"asOfDate":"2025-03-31","restatedValue":{"raw":0.39}},{"asOfDate":"2025-06-30","restatedValue":{"raw":0.40}},{"asOfDate":"2025-09-30","restatedValue":{"raw":0.43}},{"asOfDate":"2025-12-31","restatedValue":{"raw":0.49}},{"asOfDate":"2026-03-31","restatedValue":{"raw":0.50}}]},{"EQ4P8_3M":[{"asOfDate":"2025-06-30","restatedValue":{"raw":0.8}}]}],"error":null}}"#)
        }

        let statement = try await client.financialStatement(symbol: "MU", kind: .income, frequency: .quarterly)
        XCTAssertEqual(statement.dates, ["2026-03-31", "2025-12-31", "2025-09-30", "2025-06-30"])
        XCTAssertEqual(statement.value(for: "DividendPerShare", asOfDate: "2025-06-30"), 0)
        XCTAssertEqual(statement.value(for: "DividendPerShare", asOfDate: "2025-09-30"), 0.43)
        XCTAssertEqual(statement.value(for: "DividendPerShare", asOfDate: "2025-12-31"), 0.45)
        XCTAssertEqual(statement.latestValue(for: "DividendPerShare"), 0.50)
        XCTAssertEqual(statement.latestValue(for: "DilutedEPS"), 0.8)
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

    private static func statementTypes(url: URL) -> [Substring] {
        URLComponents(url: url, resolvingAgainstBaseURL: false)?
            .queryItems?.first(where: { $0.name == "type" })?.value?.split(separator: ",") ?? []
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
