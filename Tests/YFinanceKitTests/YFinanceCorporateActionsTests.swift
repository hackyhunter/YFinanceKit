import XCTest
@testable import YFinanceKit

final class YFinanceCorporateActionsTests: XCTestCase {
    func testUpcomingEventsPreserveExchangeLocalDatesAndAmounts() throws {
        let events: YFJSONValue = .array([
            .object([
                "message": .string("Dividend announced"),
                "meta": .object([
                    "eventType": .string("DIVIDEND"),
                    "dateEpochMs": .number(1_796_101_200_000),
                    "amount": .string("0.53")
                ])
            ]),
            .object([
                "message": .string("Split announced"),
                "meta": .object([
                    "eventType": .string("SPLIT"),
                    "dateEpochMs": .number(1_796_101_200_000),
                    "splitRatio": .string("1:20")
                ])
            ])
        ])
        let zone = try XCTUnwrap(TimeZone(identifier: "America/New_York"))
        let table = YFTicker.corporateActionsTable(from: events, timeZone: zone)
        XCTAssertEqual(table.rows.count, 2)
        XCTAssertEqual(table.rows[0]["Date"]?.stringValue, "2026-12-01")
        XCTAssertEqual(table.rows[0]["Amount"]?.doubleValue, 0.53)
        XCTAssertEqual(table.rows[1]["Ratio"]?.stringValue, "1:20")
    }

    func testEmptyEventsProduceEmptyTable() {
        let table = YFTicker.corporateActionsTable(
            from: .array([]), timeZone: TimeZone(secondsFromGMT: 0)!
        )
        XCTAssertTrue(table.rows.isEmpty)
        XCTAssertEqual(table.columns, ["Date", "Type", "Amount", "Ratio", "Description"])
    }
}
