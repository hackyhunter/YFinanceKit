import XCTest
@testable import YFinanceKit

final class YFinanceTopAnalystsTests: XCTestCase {
    func testAnalystScoreNormalizationAndOptionalFields() {
        let input: YFJSONValue = .array([
            .object([
                "analyst": .string("Wedbush"),
                "fin_score": .object(["raw": .number(72.2), "fmt": .string("72")]),
                "dir": .object(["raw": .number(70.5)]),
                "pt": .object(["raw": .number(95.1)]),
                "rating_current": .string("Outperform"),
                "pt_current": .number(298),
                "announcement_date": .string("2026-10-30")
            ]),
            .object(["analyst": .string("UBS")])
        ])
        let table = YFTicker.topAnalystsTable(from: input)
        XCTAssertEqual(table.rows.count, 2)
        XCTAssertEqual(table.rows[0]["Firm"]?.stringValue, "Wedbush")
        XCTAssertEqual(table.rows[0]["Overall Score"]?.doubleValue, 72.2)
        XCTAssertEqual(table.rows[0]["Price Target"]?.doubleValue, 298)
        XCTAssertEqual(table.rows[0]["Date"]?.stringValue, "2026-10-30")
        XCTAssertEqual(table.rows[1]["Firm"]?.stringValue, "UBS")
        XCTAssertEqual(table.rows[1]["Price Target"], .null)
    }
}
