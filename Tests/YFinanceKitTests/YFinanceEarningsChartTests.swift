import XCTest
@testable import YFinanceKit

final class YFinanceEarningsChartTests: XCTestCase {
    private let module: YFJSONValue = .object([
        "financialCurrency": .string("USD"),
        "financialsChart": .object([
            "yearly": .array([
                .object(["date": .number(2025), "revenue": .number(120),
                         "earnings": .number(30), "profitMargin": .number(0.25)])
            ]),
            "quarterly": .array([
                .object(["date": .string("4Q2025"), "fiscalQuarter": .string("1Q2026"),
                         "revenue": .number(40), "earnings": .number(11),
                         "profitMargin": .number(0.275)])
            ])
        ])
    ])

    func testYearlyEarningsTableSelectsAnnualRows() {
        let table = YFTicker.earningsChartTable(from: module, frequency: .yearly)
        XCTAssertEqual(table.columns, ["Year", "Revenue", "Earnings", "Profit Margin"])
        XCTAssertEqual(table.rows.count, 1)
        XCTAssertEqual(table.rows[0]["Year"]?.intValue, 2025)
        XCTAssertEqual(table.rows[0]["Revenue"]?.doubleValue, 120)
        XCTAssertEqual(table.rows[0]["Earnings"]?.doubleValue, 30)
    }

    func testQuarterlyEarningsTableSelectsQuarterRows() {
        let table = YFTicker.earningsChartTable(from: module, frequency: .quarterly)
        XCTAssertEqual(table.columns.first, "Quarter")
        XCTAssertEqual(table.rows[0]["Quarter"]?.stringValue, "4Q2025")
        XCTAssertEqual(table.rows[0]["Earnings"]?.doubleValue, 11)
    }
}
