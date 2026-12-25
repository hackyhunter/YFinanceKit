public typealias Ticker = YFTicker
public typealias Tickers = YFTickers
public typealias Lookup = YFLookup
public typealias Search = YFSearch
public typealias Market = YFMarket
public typealias Sector = YFSector
public typealias Industry = YFIndustry
public typealias Calendars = YFCalendars
public typealias CalendarQuery = YFCalendarQuery
public typealias WebSocket = YFWebSocket
public typealias AsyncWebSocket = YFAsyncWebSocket
public typealias EquityQuery = YFScreenerQuery
public typealias FundQuery = YFScreenerQuery
public typealias ETFQuery = YFScreenerQuery
public typealias Auth = YFAuth

/// Python-yfinance compatibility version targeted by this Swift port.
public let __version__ = "1.7.0"
public let __author__ = "Ran Aroussi"
public let version = __version__

public enum YFinanceKitBuildInfo {
    /// Swift package implementation version. Kept separate from Python yfinance
    /// compatibility so consumers can reason about both independently.
    public static let packageVersion = "0.2.0-dev.4"
    public static let upstreamVersion = "1.7.0"
    public static let upstreamCommit = "3d9d2f0cacb662bff689874cd6113bae3a30a885"
    public static let upstreamDate = "2026-08-26"
    /// Most recent upstream release inspected for targeted ports; not a blanket
    /// compatibility claim. The original compatibility target remains above.
    public static let reviewedUpstreamVersion = "1.9.0"
    public static let reviewedUpstreamCommit = "76a51077463d0d493fd11c6dfb5790d26c01f5c3"
    public static let reviewedUpstreamDate = "2026-12-17"
    public static let implementation = "Swift"
}

public let yfinancekit_version = YFinanceKitBuildInfo.packageVersion
public let yfinance_upstream_version = YFinanceKitBuildInfo.upstreamVersion
public let yfinance_upstream_commit = YFinanceKitBuildInfo.upstreamCommit

public let config = YFConfigStore.shared

public func set_config(proxy: String? = nil, retries: Int? = nil) async {
    await YF.setConfig(proxy: proxy, retries: retries)
}

public func set_tz_cache_location(_ path: String) async {
    await YF.setTZCacheLocation(path)
}

public func set_cache_location(_ path: String) async {
    await YF.setTZCacheLocation(path)
}

public func enable_debug_mode(_ enabled: Bool = true) async {
    await YF.enableDebugMode(enabled)
}
