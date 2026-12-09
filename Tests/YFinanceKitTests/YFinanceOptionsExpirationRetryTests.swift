import XCTest
@testable import YFinanceKit

private actor OptionsFetchFixture {
    private var responses: [YFJSONValue]
    private(set) var count = 0

    init(_ responses: [YFJSONValue]) {
        self.responses = responses
    }

    func fetch() throws -> YFJSONValue {
        count += 1
        guard !responses.isEmpty else {
            throw YFinanceError.missingData("Fixture exhausted")
        }
        return responses.removeFirst()
    }
}

final class YFinanceOptionsExpirationRetryTests: XCTestCase {
    private func response(_ dates: [Int]) -> YFJSONValue {
        .object([
            "optionChain": .object([
                "result": .array([.object([
                    "expirationDates": .array(dates.map { .number(Double($0)) })
                ])])
            ])
        ])
    }

    func testDefaultZeroRetriesRejectsMissingDate() async {
        let fixture = OptionsFetchFixture([response([1794556800]), response([1795161600])])
        do {
            _ = try await YFTicker.resolveExpirationEpoch("2026-11-20", retries: 0) {
                try await fixture.fetch()
            }
            XCTFail("Expected missing date error")
        } catch {
            XCTAssertTrue(String(describing: error).contains("cannot be found"))
        }
        let calls = await fixture.count
        XCTAssertEqual(calls, 1)
    }

    func testConfiguredRetryRecoversMissingExpiration() async throws {
        let fixture = OptionsFetchFixture([response([1794556800]), response([1795161600])])
        let epoch = try await YFTicker.resolveExpirationEpoch("2026-11-20", retries: 1) {
            try await fixture.fetch()
        }
        XCTAssertEqual(epoch, 1795161600)
        let calls = await fixture.count
        XCTAssertEqual(calls, 2)
    }

    func testMissingDateExhaustsExactlyConfiguredRetries() async {
        let fixture = OptionsFetchFixture(Array(repeating: response([1794556800]), count: 3))
        do {
            _ = try await YFTicker.resolveExpirationEpoch("2099-01-01", retries: 2) {
                try await fixture.fetch()
            }
            XCTFail("Expected invalid expiration")
        } catch {
            XCTAssertTrue(String(describing: error).contains("cannot be found"))
        }
        let calls = await fixture.count
        XCTAssertEqual(calls, 3)
    }

    func testTransportErrorDoesNotRetry() async {
        let fixture = OptionsFetchFixture([])
        do {
            _ = try await YFTicker.resolveExpirationEpoch("2026-11-20", retries: 2) {
                try await fixture.fetch()
            }
            XCTFail("Expected transport error")
        } catch {
            XCTAssertTrue(String(describing: error).contains("Fixture exhausted"))
        }
        let calls = await fixture.count
        XCTAssertEqual(calls, 1)
    }
}
