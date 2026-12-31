import Foundation

public enum YFFinancialStatementKind: String, CaseIterable, Sendable {
    case income
    case balanceSheet = "balance-sheet"
    case cashFlow = "cash-flow"
}

public enum YFFundamentalsFetchMode: String, Sendable {
    case singleRequest
    case chunkedFallback
}

public struct YFFinancialPoint: Sendable, Equatable {
    public let asOfDate: String
    public let value: Double
    public let currencyCode: String?
    public let periodType: String?

    public init(asOfDate: String, value: Double, currencyCode: String? = nil, periodType: String? = nil) {
        self.asOfDate = asOfDate
        self.value = value
        self.currencyCode = currencyCode
        self.periodType = periodType
    }
}

/// A typed view over Yahoo's fundamentals-timeseries response.
///
/// `values` is keyed by the same metric names used by Python yfinance, for
/// example `TotalRevenue`, `NetIncome`, `TotalAssets`, and `FreeCashFlow`.
public struct YFFinancialStatementSeries: Sendable {
    public let symbol: String
    public let kind: YFFinancialStatementKind
    public let frequency: YFFinancialFrequency
    public let metricOrder: [String]
    public let values: [String: [YFFinancialPoint]]
    public let fetchMode: YFFundamentalsFetchMode
    public let raw: YFJSONValue

    public init(
        symbol: String,
        kind: YFFinancialStatementKind,
        frequency: YFFinancialFrequency,
        metricOrder: [String],
        values: [String: [YFFinancialPoint]],
        fetchMode: YFFundamentalsFetchMode,
        raw: YFJSONValue
    ) {
        self.symbol = symbol
        self.kind = kind
        self.frequency = frequency
        self.metricOrder = metricOrder
        self.values = values
        self.fetchMode = fetchMode
        self.raw = raw
    }

    public var dates: [String] {
        Array(Set(values.values.flatMap { $0.map(\.asOfDate) })).sorted(by: >)
    }

    public func points(for metric: String) -> [YFFinancialPoint] {
        (values[metric] ?? []).sorted { $0.asOfDate > $1.asOfDate }
    }

    public func latestValue(for metric: String) -> Double? {
        points(for: metric).first?.value
    }

    public func value(for metric: String, asOfDate: String) -> Double? {
        values[metric]?.first(where: { $0.asOfDate == asOfDate })?.value
    }

    /// Python-like statement orientation: one metric per row, periods as columns.
    public func table(maxPeriods: Int? = nil) -> YFTable {
        var selectedDates = dates
        if let maxPeriods {
            selectedDates = Array(selectedDates.prefix(max(0, maxPeriods)))
        }

        let orderedMetrics = metricOrder.filter { values[$0] != nil }
        let rows: [[String: YFJSONValue]] = orderedMetrics.map { metric in
            var row: [String: YFJSONValue] = ["Metric": .string(metric)]
            for date in selectedDates {
                row[date] = value(for: metric, asOfDate: date).map(YFJSONValue.number) ?? .null
            }
            return row
        }
        return YFTable(columns: ["Metric"] + selectedDates, rows: rows)
    }

    /// App-friendly orientation: one period per row, metrics as columns.
    public func periodTable(maxPeriods: Int? = nil) -> YFTable {
        var selectedDates = dates
        if let maxPeriods {
            selectedDates = Array(selectedDates.prefix(max(0, maxPeriods)))
        }
        let orderedMetrics = metricOrder.filter { values[$0] != nil }
        let rows: [[String: YFJSONValue]] = selectedDates.map { date in
            var row: [String: YFJSONValue] = ["Date": .string(date)]
            for metric in orderedMetrics {
                row[metric] = value(for: metric, asOfDate: date).map(YFJSONValue.number) ?? .null
            }
            return row
        }
        return YFTable(columns: ["Date"] + orderedMetrics, rows: rows)
    }
}

private enum YFFundamentalKeys {
    // Yahoo's financials dataIdV2 identifiers; retain legacy values when present.
    static let incomeV2: [String: String] = [
        "TotalRevenue": "EQ2CG",
        "DilutedEPS": "EQ4P8",
        "BasicEPS": "EQBQ4",
        "DilutedAverageShares": "EQAFC",
        "BasicAverageShares": "EQEZO",
        "DividendPerShare": "EQNN0",
    ]

    static func v2Keys(for kind: YFFinancialStatementKind) -> [String: String] {
        switch kind {
        case .income: return incomeV2
        case .balanceSheet: return ["TotalAssets": "EQYZU"]
        case .cashFlow: return ["OperatingCashFlow": "EQ7Q1"]
        }
    }

    static let income: [String] = [
        "TaxEffectOfUnusualItems", "TaxRateForCalcs", "NormalizedEBITDA", "NormalizedDilutedEPS",
        "NormalizedBasicEPS", "TotalUnusualItems", "TotalUnusualItemsExcludingGoodwill",
        "NetIncomeFromContinuingOperationNetMinorityInterest", "ReconciledDepreciation",
        "ReconciledCostOfRevenue", "EBITDA", "EBIT", "NetInterestIncome", "InterestExpense",
        "InterestIncome", "ContinuingAndDiscontinuedDilutedEPS", "ContinuingAndDiscontinuedBasicEPS",
        "NormalizedIncome", "NetIncomeFromContinuingAndDiscontinuedOperation", "TotalExpenses",
        "RentExpenseSupplemental", "ReportedNormalizedDilutedEPS", "ReportedNormalizedBasicEPS",
        "TotalOperatingIncomeAsReported", "DividendPerShare", "DilutedAverageShares", "BasicAverageShares",
        "DilutedEPS", "DilutedEPSOtherGainsLosses", "TaxLossCarryforwardDilutedEPS",
        "DilutedAccountingChange", "DilutedExtraordinary", "DilutedDiscontinuousOperations",
        "DilutedContinuousOperations", "BasicEPS", "BasicEPSOtherGainsLosses", "TaxLossCarryforwardBasicEPS",
        "BasicAccountingChange", "BasicExtraordinary", "BasicDiscontinuousOperations",
        "BasicContinuousOperations", "DilutedNIAvailtoComStockholders", "AverageDilutionEarnings",
        "NetIncomeCommonStockholders", "OtherunderPreferredStockDividend", "PreferredStockDividends",
        "NetIncome", "MinorityInterests", "NetIncomeIncludingNoncontrollingInterests",
        "NetIncomeFromTaxLossCarryforward", "NetIncomeExtraordinary", "NetIncomeDiscontinuousOperations",
        "NetIncomeContinuousOperations", "EarningsFromEquityInterestNetOfTax", "TaxProvision",
        "PretaxIncome", "OtherIncomeExpense", "OtherNonOperatingIncomeExpenses", "SpecialIncomeCharges",
        "GainOnSaleOfPPE", "GainOnSaleOfBusiness", "OtherSpecialCharges", "WriteOff",
        "ImpairmentOfCapitalAssets", "RestructuringAndMergernAcquisition", "SecuritiesAmortization",
        "EarningsFromEquityInterest", "GainOnSaleOfSecurity", "NetNonOperatingInterestIncomeExpense",
        "TotalOtherFinanceCost", "InterestExpenseNonOperating", "InterestIncomeNonOperating",
        "OperatingIncome", "OperatingExpense", "OtherOperatingExpenses", "OtherTaxes",
        "ProvisionForDoubtfulAccounts", "DepreciationAmortizationDepletionIncomeStatement",
        "DepletionIncomeStatement", "DepreciationAndAmortizationInIncomeStatement", "Amortization",
        "AmortizationOfIntangiblesIncomeStatement", "DepreciationIncomeStatement", "ResearchAndDevelopment",
        "SellingGeneralAndAdministration", "SellingAndMarketingExpense", "GeneralAndAdministrativeExpense",
        "OtherGandA", "InsuranceAndClaims", "RentAndLandingFees", "SalariesAndWages", "GrossProfit",
        "CostOfRevenue", "TotalRevenue", "ExciseTaxes", "OperatingRevenue", "LossAdjustmentExpense",
        "NetPolicyholderBenefitsAndClaims", "PolicyholderBenefitsGross", "PolicyholderBenefitsCeded",
        "OccupancyAndEquipment", "ProfessionalExpenseAndContractServicesExpense", "OtherNonInterestExpense",
    ]

    static let balanceSheet: [String] = [
        "TreasurySharesNumber", "PreferredSharesNumber", "OrdinarySharesNumber", "ShareIssued", "NetDebt",
        "TotalDebt", "TangibleBookValue", "InvestedCapital", "WorkingCapital", "NetTangibleAssets",
        "CapitalLeaseObligations", "CommonStockEquity", "PreferredStockEquity", "TotalCapitalization",
        "TotalEquityGrossMinorityInterest", "MinorityInterest", "StockholdersEquity", "OtherEquityInterest",
        "GainsLossesNotAffectingRetainedEarnings", "OtherEquityAdjustments", "FixedAssetsRevaluationReserve",
        "ForeignCurrencyTranslationAdjustments", "MinimumPensionLiabilities", "UnrealizedGainLoss",
        "TreasuryStock", "RetainedEarnings", "AdditionalPaidInCapital", "CapitalStock", "OtherCapitalStock",
        "CommonStock", "PreferredStock", "TotalPartnershipCapital", "GeneralPartnershipCapital",
        "LimitedPartnershipCapital", "TotalLiabilitiesNetMinorityInterest",
        "TotalNonCurrentLiabilitiesNetMinorityInterest", "OtherNonCurrentLiabilities",
        "LiabilitiesHeldforSaleNonCurrent", "RestrictedCommonStock", "PreferredSecuritiesOutsideStockEquity",
        "DerivativeProductLiabilities", "EmployeeBenefits", "NonCurrentPensionAndOtherPostretirementBenefitPlans",
        "NonCurrentAccruedExpenses", "DuetoRelatedPartiesNonCurrent", "TradeandOtherPayablesNonCurrent",
        "NonCurrentDeferredLiabilities", "NonCurrentDeferredRevenue", "NonCurrentDeferredTaxesLiabilities",
        "LongTermDebtAndCapitalLeaseObligation", "LongTermCapitalLeaseObligation", "LongTermDebt",
        "LongTermProvisions", "CurrentLiabilities", "OtherCurrentLiabilities", "CurrentDeferredLiabilities",
        "CurrentDeferredRevenue", "CurrentDeferredTaxesLiabilities", "CurrentDebtAndCapitalLeaseObligation",
        "CurrentCapitalLeaseObligation", "CurrentDebt", "OtherCurrentBorrowings", "LineOfCredit",
        "CommercialPaper", "CurrentNotesPayable", "PensionandOtherPostRetirementBenefitPlansCurrent",
        "CurrentProvisions", "PayablesAndAccruedExpenses", "CurrentAccruedExpenses", "InterestPayable",
        "Payables", "OtherPayable", "DuetoRelatedPartiesCurrent", "DividendsPayable", "TotalTaxPayable",
        "IncomeTaxPayable", "AccountsPayable", "TotalAssets", "TotalNonCurrentAssets", "OtherNonCurrentAssets",
        "DefinedPensionBenefit", "NonCurrentPrepaidAssets", "NonCurrentDeferredAssets",
        "NonCurrentDeferredTaxesAssets", "DuefromRelatedPartiesNonCurrent", "NonCurrentNoteReceivables",
        "NonCurrentAccountsReceivable", "FinancialAssets", "InvestmentsAndAdvances", "OtherInvestments",
        "InvestmentinFinancialAssets", "HeldToMaturitySecurities", "AvailableForSaleSecurities",
        "FinancialAssetsDesignatedasFairValueThroughProfitorLossTotal", "TradingSecurities",
        "LongTermEquityInvestment", "InvestmentsinJointVenturesatCost",
        "InvestmentsInOtherVenturesUnderEquityMethod", "InvestmentsinAssociatesatCost",
        "InvestmentsinSubsidiariesatCost", "InvestmentProperties", "GoodwillAndOtherIntangibleAssets",
        "OtherIntangibleAssets", "Goodwill", "NetPPE", "AccumulatedDepreciation", "GrossPPE", "Leases",
        "ConstructionInProgress", "OtherProperties", "MachineryFurnitureEquipment", "BuildingsAndImprovements",
        "LandAndImprovements", "Properties", "CurrentAssets", "OtherCurrentAssets", "HedgingAssetsCurrent",
        "AssetsHeldForSaleCurrent", "CurrentDeferredAssets", "CurrentDeferredTaxesAssets", "RestrictedCash",
        "PrepaidAssets", "Inventory", "InventoriesAdjustmentsAllowances", "OtherInventories", "FinishedGoods",
        "WorkInProcess", "RawMaterials", "Receivables", "ReceivablesAdjustmentsAllowances", "OtherReceivables",
        "DuefromRelatedPartiesCurrent", "TaxesReceivable", "AccruedInterestReceivable", "NotesReceivable",
        "LoansReceivable", "AccountsReceivable", "AllowanceForDoubtfulAccountsReceivable",
        "GrossAccountsReceivable", "CashCashEquivalentsAndShortTermInvestments", "OtherShortTermInvestments",
        "CashAndCashEquivalents", "CashEquivalents", "CashFinancial", "CashCashEquivalentsAndFederalFundsSold",
        "FixedMaturityInvestments", "EquityInvestments", "NetLoan", "DeferredAssets",
    ]

    static let cashFlow: [String] = [
        "ForeignSales", "DomesticSales", "AdjustedGeographySegmentData", "FreeCashFlow",
        "RepurchaseOfCapitalStock", "RepaymentOfDebt", "IssuanceOfDebt", "IssuanceOfCapitalStock",
        "CapitalExpenditure", "InterestPaidSupplementalData", "IncomeTaxPaidSupplementalData", "EndCashPosition",
        "OtherCashAdjustmentOutsideChangeinCash", "BeginningCashPosition", "EffectOfExchangeRateChanges",
        "ChangesInCash", "OtherCashAdjustmentInsideChangeinCash", "CashFlowFromDiscontinuedOperation",
        "FinancingCashFlow", "CashFromDiscontinuedFinancingActivities", "CashFlowFromContinuingFinancingActivities",
        "NetOtherFinancingCharges", "InterestPaidCFF", "ProceedsFromStockOptionExercised", "CashDividendsPaid",
        "PreferredStockDividendPaid", "CommonStockDividendPaid", "NetPreferredStockIssuance",
        "PreferredStockPayments", "PreferredStockIssuance", "NetCommonStockIssuance", "CommonStockPayments",
        "CommonStockIssuance", "NetIssuancePaymentsOfDebt", "NetShortTermDebtIssuance", "ShortTermDebtPayments",
        "ShortTermDebtIssuance", "NetLongTermDebtIssuance", "LongTermDebtPayments", "LongTermDebtIssuance",
        "InvestingCashFlow", "CashFromDiscontinuedInvestingActivities", "CashFlowFromContinuingInvestingActivities",
        "NetOtherInvestingChanges", "InterestReceivedCFI", "DividendsReceivedCFI", "NetInvestmentPurchaseAndSale",
        "SaleOfInvestment", "PurchaseOfInvestment", "NetInvestmentPropertiesPurchaseAndSale",
        "SaleOfInvestmentProperties", "PurchaseOfInvestmentProperties", "NetBusinessPurchaseAndSale",
        "SaleOfBusiness", "PurchaseOfBusiness", "NetIntangiblesPurchaseAndSale", "SaleOfIntangibles",
        "PurchaseOfIntangibles", "NetPPEPurchaseAndSale", "SaleOfPPE", "PurchaseOfPPE",
        "CapitalExpenditureReported", "OperatingCashFlow", "CashFromDiscontinuedOperatingActivities",
        "CashFlowFromContinuingOperatingActivities", "TaxesRefundPaid", "InterestReceivedCFO", "InterestPaidCFO",
        "DividendReceivedCFO", "DividendPaidCFO", "ChangeInWorkingCapital", "ChangeInOtherWorkingCapital",
        "ChangeInOtherCurrentLiabilities", "ChangeInOtherCurrentAssets", "ChangeInPayablesAndAccruedExpense",
        "ChangeInAccruedExpense", "ChangeInInterestPayable", "ChangeInPayable", "ChangeInDividendPayable",
        "ChangeInAccountPayable", "ChangeInTaxPayable", "ChangeInIncomeTaxPayable", "ChangeInPrepaidAssets",
        "ChangeInInventory", "ChangeInReceivables", "ChangesInAccountReceivables", "OtherNonCashItems",
        "ExcessTaxBenefitFromStockBasedCompensation", "StockBasedCompensation",
        "UnrealizedGainLossOnInvestmentSecurities", "ProvisionandWriteOffofAssets", "AssetImpairmentCharge",
        "AmortizationOfSecurities", "DeferredTax", "DeferredIncomeTax", "DepreciationAmortizationDepletion",
        "Depletion", "DepreciationAndAmortization", "AmortizationCashFlow", "AmortizationOfIntangibles",
        "Depreciation", "OperatingGainsLosses", "PensionAndEmployeeBenefitExpense",
        "EarningsLossesFromEquityInvestments", "GainLossOnInvestmentSecurities",
        "NetForeignCurrencyExchangeGainLoss", "GainLossOnSaleOfPPE", "GainLossOnSaleOfBusiness",
        "NetIncomeFromContinuingOperations", "CashFlowsfromusedinOperatingActivitiesDirect",
        "TaxesRefundPaidDirect", "InterestReceivedDirect", "InterestPaidDirect", "DividendsReceivedDirect",
        "DividendsPaidDirect", "ClassesofCashPayments", "OtherCashPaymentsfromOperatingActivities",
        "PaymentsonBehalfofEmployees", "PaymentstoSuppliersforGoodsandServices",
        "ClassesofCashReceiptsfromOperatingActivities", "OtherCashReceiptsfromOperatingActivities",
        "ReceiptsfromGovernmentGrants", "ReceiptsfromCustomers",
    ]

    static func keys(for kind: YFFinancialStatementKind) -> [String] {
        switch kind {
        case .income: return income
        case .balanceSheet: return balanceSheet
        case .cashFlow: return cashFlow
        }
    }
}

public extension YFinanceClient {
    /// Fetches a complete Yahoo financial statement from the fundamentals-timeseries API.
    ///
    /// The fast path sends one request. If Yahoo returns an empty payload (or the
    /// request fails), the call falls back to 60-metric chunks, matching upstream
    /// yfinance 1.5.1+ behavior for restrictive proxies/NATs that drop long URLs.
    /// All chunks must return valid envelopes; a valid empty chunk is allowed
    /// because individual financial metrics can be absent for a given security.
    func financialStatement(
        symbol: String,
        kind: YFFinancialStatementKind,
        frequency: YFFinancialFrequency = .yearly,
        timeout: TimeInterval? = 15
    ) async throws -> YFFinancialStatementSeries {
        if kind == .balanceSheet && frequency == .trailing {
            throw YFinanceError.invalidRequest("Trailing balance sheet is not supported by Yahoo fundamentals-timeseries")
        }

        let cleanedSymbol = symbol.trimmingCharacters(in: .whitespacesAndNewlines).uppercased()
        guard !cleanedSymbol.isEmpty else {
            throw YFinanceError.invalidRequest("symbol cannot be empty")
        }

        let prefix: String
        switch frequency {
        case .yearly: prefix = "annual"
        case .quarterly: prefix = "quarterly"
        case .trailing: prefix = "trailing"
        }

        let keys = YFFundamentalKeys.keys(for: kind)
        let suffix: String
        switch frequency {
        case .yearly: suffix = "12M"
        case .quarterly: suffix = "3M"
        case .trailing: suffix = "TTM"
        }
        let v2Names = YFFundamentalKeys.v2Keys(for: kind)
        let fallbackCodes = v2Names.mapValues { "\($0)_\(suffix)" }
        let types = keys.map { prefix + $0 } + keys.compactMap { fallbackCodes[$0] }

        let raw: YFJSONValue
        let mode: YFFundamentalsFetchMode
        do {
            let single = try await fundamentalsPayload(
                symbol: cleanedSymbol,
                types: types,
                timeout: timeout
            )
            if try Self.fundamentalsResult(from: single).isEmpty {
                throw YFinanceError.missingData("Empty fundamentals-timeseries result")
            }
            raw = single
            mode = .singleRequest
        } catch {
            guard Self.shouldFallbackToChunkedFundamentals(after: error) else {
                throw error
            }
            raw = try await fundamentalsChunkedPayload(
                symbol: cleanedSymbol,
                types: types,
                chunkSize: 60,
                timeout: timeout
            )
            mode = .chunkedFallback
        }

        let result = try Self.fundamentalsResult(from: raw)
        guard !result.isEmpty else {
            throw YFinanceError.missingData("Empty fundamentals-timeseries result for \(cleanedSymbol)")
        }

        var values: [String: [YFFinancialPoint]] = [:]
        var legacyDates = Set<String>()
        for item in result {
            guard let object = item.objectValue else { continue }
            for (typeName, encodedPoints) in object {
                guard typeName.hasPrefix(prefix), let points = encodedPoints.arrayValue else { continue }
                let metric = String(typeName.dropFirst(prefix.count))
                guard keys.contains(metric) else { continue }

                for point in points {
                    guard let date = point["asOfDate"]?.stringValue else { continue }
                    // A null value still identifies a column that Yahoo reported.
                    legacyDates.insert(date)
                    guard let value = point["reportedValue"]?["raw"]?.doubleValue,
                          value.isFinite else {
                        continue
                    }
                    let parsed = YFFinancialPoint(
                        asOfDate: date,
                        value: value,
                        currencyCode: point["currencyCode"]?.stringValue,
                        periodType: point["periodType"]?.stringValue
                    )
                    values[metric, default: []].append(parsed)
                }
            }
        }

        // Yahoo can leave an entire legacy row empty or stop updating its periods.
        // Preserve all reported legacy values (including zero); modern identifiers
        // fill missing rows, existing statement columns and newly reported periods.
        // An existing row must not grow older columns based only on its v2 history.
        let latestLegacyDate = legacyDates.max()
        let legacyMetrics = Set(values.keys)
        let fallbackPoints = fallbackCodes.mapValues { Self.dataIdV2Points(in: result, code: $0) }

        // Missing rows may introduce dates, just as the upstream missing-row
        // fallback did before filling gaps in existing rows. Resolve them first
        // so eligibility does not depend on dictionary/metric iteration order.
        var statementDates = legacyDates
        for metric in keys where !legacyMetrics.contains(metric) {
            guard let points = fallbackPoints[metric], !points.isEmpty else { continue }
            values[metric] = points
            statementDates.formUnion(points.map(\.asOfDate))
        }

        for metric in keys where legacyMetrics.contains(metric) {
            guard let points = fallbackPoints[metric], let legacy = values[metric] else { continue }
            let reportedDates = Set(legacy.map(\.asOfDate))
            let missing = points.filter { point in
                !reportedDates.contains(point.asOfDate) &&
                    (statementDates.contains(point.asOfDate) ||
                     (latestLegacyDate.map { point.asOfDate > $0 } ?? true))
            }
            values[metric, default: []].append(contentsOf: missing)
        }

        for metric in values.keys {
            var deduped: [String: YFFinancialPoint] = [:]
            for point in values[metric] ?? [] {
                deduped[point.asOfDate] = point
            }
            values[metric] = deduped.values.sorted { $0.asOfDate > $1.asOfDate }
        }

        // A metadata-only or otherwise unusable response is not a successful
        // statement. Do not cache or display it as a verified empty result.
        guard !values.isEmpty else {
            throw YFinanceError.missingData("No usable financial statement values for \(cleanedSymbol)")
        }

        return YFFinancialStatementSeries(
            symbol: cleanedSymbol,
            kind: kind,
            frequency: frequency,
            metricOrder: keys,
            values: values,
            fetchMode: mode,
            raw: raw
        )
    }

    // Parse a dataIdV2 result from the same single/chunked fundamentals fetch.
    // Yahoo may return reportedValue, restatedValue, or neither.
    static func dataIdV2Points(in result: [YFJSONValue], code: String) -> [YFFinancialPoint] {
        var points: [YFFinancialPoint] = []
        for item in result {
            guard let entries = item[code]?.arrayValue else { continue }
            for entry in entries {
                guard let date = entry["asOfDate"]?.stringValue,
                      let value = (entry["reportedValue"]?["raw"]?.doubleValue
                                   ?? entry["restatedValue"]?["raw"]?.doubleValue),
                      value.isFinite else { continue }
                points.append(YFFinancialPoint(
                    asOfDate: date,
                    value: value,
                    currencyCode: entry["currencyCode"]?.stringValue,
                    periodType: entry["periodType"]?.stringValue
                ))
            }
        }
        return points
    }

    private func fundamentalsPayload(
        symbol: String,
        types: [String],
        timeout: TimeInterval?
    ) async throws -> YFJSONValue {
        let start = Date(timeIntervalSince1970: 1_483_142_400) // 2016-12-31 UTC
        let end = Date().addingTimeInterval(86_400)
        return try await rawGet(
            host: .query2,
            path: "/ws/fundamentals-timeseries/v1/finance/timeseries/\(symbol)",
            queryItems: [
                URLQueryItem(name: "symbol", value: symbol),
                URLQueryItem(name: "type", value: types.joined(separator: ",")),
                URLQueryItem(name: "period1", value: String(Int(start.timeIntervalSince1970))),
                URLQueryItem(name: "period2", value: String(Int(end.timeIntervalSince1970))),
            ],
            requiresCrumb: true,
            timeout: timeout
        )
    }

    private func fundamentalsChunkedPayload(
        symbol: String,
        types: [String],
        chunkSize: Int,
        timeout: TimeInterval?
    ) async throws -> YFJSONValue {
        let safeChunkSize = max(1, chunkSize)
        var merged: [YFJSONValue] = []

        var startIndex = 0
        while startIndex < types.count {
            let endIndex = min(startIndex + safeChunkSize, types.count)
            let chunk = Array(types[startIndex..<endIndex])
            // If any chunk fails, returning the remaining data would falsely
            // report a complete statement. Let the caller choose its fallback.
            try Task.checkCancellation()
            let payload = try await fundamentalsPayload(symbol: symbol, types: chunk, timeout: timeout)
            try Task.checkCancellation()
            merged.append(contentsOf: try Self.fundamentalsResult(from: payload))
            startIndex = endIndex
        }

        if merged.isEmpty {
            throw YFinanceError.missingData("All fundamentals-timeseries chunks were empty for \(symbol)")
        }

        return .object([
            "timeseries": .object([
                "result": .array(merged),
                "error": .null,
            ]),
        ])
    }

    private static func shouldFallbackToChunkedFundamentals(after error: Error) -> Bool {
        if error is CancellationError || Task.isCancelled { return false }
        if let urlError = error as? URLError, urlError.code == .cancelled { return false }
        switch YFinanceErrorClassifier.kind(of: error) {
        case .transport, .serverUnavailable, .missingData, .decoding, .unknown:
            return true
        case .invalidRequest, .unauthorized, .forbidden, .notFound, .rateLimited, .yahooAPI:
            return false
        }
    }

    static func fundamentalsResult(from payload: YFJSONValue) throws -> [YFJSONValue] {
        guard let series = payload["timeseries"]?.objectValue else {
            throw YFinanceError.missingData("Missing fundamentals-timeseries envelope")
        }
        if let failure = series["error"], failure != .null, failure != .object([:]) {
            throw YFinanceError.serverError(
                code: failure["code"]?.stringValue ?? "fundamentals_error",
                description: failure["description"]?.stringValue ?? "Yahoo fundamentals request failed"
            )
        }
        // [] is valid sparse data. A missing, null, wrong-type, or non-object
        // result cannot be distinguished from a failed provider response.
        guard let result = series["result"]?.arrayValue,
              result.allSatisfy({ $0.objectValue != nil }) else {
            throw YFinanceError.missingData("Missing or malformed fundamentals-timeseries result")
        }
        return result
    }
}

public extension YF {
    static func financialStatement(
        _ symbol: String,
        kind: YFFinancialStatementKind,
        frequency: YFFinancialFrequency = .yearly,
        timeout: TimeInterval? = 15,
        client: YFinanceClient = YFinanceClient()
    ) async throws -> YFFinancialStatementSeries {
        try await client.financialStatement(
            symbol: symbol,
            kind: kind,
            frequency: frequency,
            timeout: timeout
        )
    }
}
