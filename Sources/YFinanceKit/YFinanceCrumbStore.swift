import Foundation

actor YFCrumbStore {
    private enum CookieStrategy: Sendable {
        case basic
        case csrf

        var alternate: CookieStrategy {
            self == .basic ? .csrf : .basic
        }
    }

    private struct CrumbFlight {
        let id: UUID
        let task: Task<String, Error>
    }

    private let session: URLSession
    private let userAgent: String
    private let crumbTTL: TimeInterval = 60 * 60 * 6
    private let defaultRequestTimeout: TimeInterval = 10

    private var crumb: String?
    private var fetchedAt: Date?
    private var cookieStrategy: CookieStrategy = .basic
    private var clearedLegacyCache = false
    private var crumbFlight: CrumbFlight?

    init(session: URLSession, userAgent: String) {
        self.session = session
        self.userAgent = userAgent
    }

    func currentCrumb(forceRefresh: Bool = false, timeout: TimeInterval? = nil) async throws -> String {
        try Task.checkCancellation()
        await clearLegacyPersistedCrumbIfNeeded()
        try Task.checkCancellation()

        if forceRefresh {
            crumb = nil
            fetchedAt = nil
            crumbFlight?.task.cancel()
            crumbFlight = nil
        } else if let crumb,
                  let fetchedAt,
                  Date().timeIntervalSince(fetchedAt) < crumbTTL {
            return crumb
        }

        if let crumbFlight {
            let value = try await crumbFlight.task.value
            try Task.checkCancellation()
            return value
        }

        let flightID = UUID()
        let effectiveTimeout = effectiveRequestTimeout(timeout)
        let task = Task<String, Error> {
            try await self.fetchFreshCrumb(timeout: effectiveTimeout)
        }
        crumbFlight = CrumbFlight(id: flightID, task: task)

        do {
            let value = try await task.value
            clearCrumbFlight(id: flightID)
            try Task.checkCancellation()
            return value
        } catch {
            clearCrumbFlight(id: flightID)
            throw error
        }
    }

    private func fetchFreshCrumb(timeout: TimeInterval) async throws -> String {
        try Task.checkCancellation()

        // Match modern yfinance's behavior: try the active Yahoo cookie strategy,
        // then fall back to the alternate strategy if Yahoo rejects it.
        let strategies = [cookieStrategy, cookieStrategy.alternate]
        var lastError: Error?

        for strategy in strategies {
            try Task.checkCancellation()
            do {
                if let freshCrumb = try await fetchCrumb(using: strategy, timeout: timeout) {
                    try Task.checkCancellation()
                    cookieStrategy = strategy
                    crumb = freshCrumb
                    fetchedAt = Date()
                    return freshCrumb
                }
            } catch {
                try Task.checkCancellation()
                // Do not switch strategies after provider backpressure or cancellation.
                if YFinanceErrorClassifier.kind(of: error) == .rateLimited { throw error }
                if YFinanceErrorClassifier.isCancellation(error) { throw CancellationError() }
                lastError = error
            }
        }

        if let lastError {
            throw lastError
        }
        throw YFinanceError.missingData("Could not fetch Yahoo crumb")
    }

    private func clearCrumbFlight(id: UUID) {
        guard crumbFlight?.id == id else { return }
        crumbFlight = nil
    }

    /// A delayed 401 for an old crumb must not invalidate a newer crumb or
    /// cancel another request's in-flight refresh.
    func refreshCrumb(after rejectedCrumb: String?, timeout: TimeInterval?) async throws -> String {
        try Task.checkCancellation()
        if let crumbFlight, crumb == nil || crumb != rejectedCrumb {
            let value = try await crumbFlight.task.value
            try Task.checkCancellation()
            return value
        }

        if let crumb, crumb == rejectedCrumb {
            // The flight may already have published its result while its first
            // subscriber has not yet cleared the flight reference.
            self.crumb = nil
            fetchedAt = nil
            crumbFlight = nil
            cookieStrategy = cookieStrategy.alternate
        }
        return try await currentCrumb(timeout: timeout)
    }

    func invalidate() async {
        crumbFlight?.task.cancel()
        crumbFlight = nil
        crumb = nil
        fetchedAt = nil
        cookieStrategy = cookieStrategy.alternate
        await clearLegacyPersistedCrumbIfNeeded(force: true)
    }

    private func fetchCrumb(using strategy: CookieStrategy, timeout: TimeInterval) async throws -> String? {
        switch strategy {
        case .basic:
            try await warmBasicCookieJar(timeout: timeout)
            guard let url = URL(string: "https://query1.finance.yahoo.com/v1/test/getcrumb") else {
                throw YFinanceError.invalidURL("https://query1.finance.yahoo.com/v1/test/getcrumb")
            }
            return try await fetchCrumb(from: url, timeout: timeout)

        case .csrf:
            try await warmCSRFCookieJar(timeout: timeout)
            guard let url = URL(string: "https://query2.finance.yahoo.com/v1/test/getcrumb") else {
                throw YFinanceError.invalidURL("https://query2.finance.yahoo.com/v1/test/getcrumb")
            }
            return try await fetchCrumb(from: url, timeout: timeout)
        }
    }

    private func warmBasicCookieJar(timeout: TimeInterval) async throws {
        guard let cookieURL = URL(string: "https://fc.yahoo.com") else {
            throw YFinanceError.invalidURL("https://fc.yahoo.com")
        }

        var request = baseRequest(url: cookieURL, timeout: timeout)
        request.setValue("text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8", forHTTPHeaderField: "Accept")

        do {
            let (_, response) = try await session.data(for: request)
            if let httpResponse = response as? HTTPURLResponse,
               httpResponse.statusCode == 429 {
                throw Self.rateLimitError(httpResponse)
            }
            // Yahoo's fc.yahoo.com bootstrap can return a non-2xx status while still
            // installing its A3 cookie. The cookie, not the page body, is the goal.
        } catch let error as YFinanceError {
            throw error
        } catch {
            throw YFinanceError.transport(error)
        }
    }

    private func warmCSRFCookieJar(timeout: TimeInterval) async throws {
        guard let consentURL = URL(string: "https://guce.yahoo.com/consent") else {
            throw YFinanceError.invalidURL("https://guce.yahoo.com/consent")
        }

        var request = baseRequest(url: consentURL, timeout: timeout)
        request.setValue("text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8", forHTTPHeaderField: "Accept")

        let data: Data
        let response: URLResponse
        do {
            (data, response) = try await session.data(for: request)
        } catch {
            throw YFinanceError.transport(error)
        }

        guard let httpResponse = response as? HTTPURLResponse else {
            throw YFinanceError.missingData("Expected HTTPURLResponse while fetching Yahoo consent")
        }
        if httpResponse.statusCode == 429 {
            throw Self.rateLimitError(httpResponse)
        }
        guard (200...399).contains(httpResponse.statusCode) else {
            throw YFinanceError.httpStatus(httpResponse.statusCode)
        }

        let html = String(decoding: data, as: UTF8.self)
        guard let csrfToken = inputValue(named: "csrfToken", in: html),
              let sessionId = inputValue(named: "sessionId", in: html) else {
            throw YFinanceError.missingData("Yahoo consent page did not contain csrfToken/sessionId")
        }

        let formItems = [
            URLQueryItem(name: "agree", value: "agree"),
            URLQueryItem(name: "agree", value: "agree"),
            URLQueryItem(name: "consentUUID", value: "default"),
            URLQueryItem(name: "sessionId", value: sessionId),
            URLQueryItem(name: "csrfToken", value: csrfToken),
            URLQueryItem(name: "originalDoneUrl", value: "https://finance.yahoo.com/"),
            URLQueryItem(name: "namespace", value: "yahoo"),
        ]

        var formComponents = URLComponents()
        formComponents.queryItems = formItems
        let formData = Data((formComponents.percentEncodedQuery ?? "").utf8)

        guard var collectComponents = URLComponents(string: "https://consent.yahoo.com/v2/collectConsent") else {
            throw YFinanceError.invalidURL("https://consent.yahoo.com/v2/collectConsent")
        }
        collectComponents.queryItems = [URLQueryItem(name: "sessionId", value: sessionId)]
        guard let collectURL = collectComponents.url else {
            throw YFinanceError.invalidURL("Yahoo collectConsent URL")
        }

        var post = baseRequest(url: collectURL, timeout: timeout)
        post.httpMethod = "POST"
        post.httpBody = formData
        post.setValue("application/x-www-form-urlencoded", forHTTPHeaderField: "Content-Type")
        post.setValue("text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8", forHTTPHeaderField: "Accept")

        do {
            let (_, postResponse) = try await session.data(for: post)
            if let postHTTP = postResponse as? HTTPURLResponse {
                if postHTTP.statusCode == 429 {
                    throw Self.rateLimitError(postHTTP)
                }
                guard (200...399).contains(postHTTP.statusCode) else {
                    throw YFinanceError.httpStatus(postHTTP.statusCode)
                }
            }
        } catch let error as YFinanceError {
            throw error
        } catch {
            throw YFinanceError.transport(error)
        }

        guard var copyComponents = URLComponents(string: "https://guce.yahoo.com/copyConsent") else {
            throw YFinanceError.invalidURL("https://guce.yahoo.com/copyConsent")
        }
        copyComponents.queryItems = [URLQueryItem(name: "sessionId", value: sessionId)]
        guard let copyURL = copyComponents.url else {
            throw YFinanceError.invalidURL("Yahoo copyConsent URL")
        }

        var copy = baseRequest(url: copyURL, timeout: timeout)
        copy.setValue("text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8", forHTTPHeaderField: "Accept")

        do {
            let (_, copyResponse) = try await session.data(for: copy)
            if let copyHTTP = copyResponse as? HTTPURLResponse,
               copyHTTP.statusCode == 429 {
                throw Self.rateLimitError(copyHTTP)
            }
            // copyConsent has historically been tolerant of redirects/non-2xx
            // responses as long as it installs the final Yahoo cookie.
        } catch let error as YFinanceError {
            throw error
        } catch {
            throw YFinanceError.transport(error)
        }
    }

    private func fetchCrumb(from url: URL, timeout: TimeInterval) async throws -> String? {
        var request = baseRequest(url: url, timeout: timeout)
        request.setValue("text/plain,application/json;q=0.9,*/*;q=0.8", forHTTPHeaderField: "Accept")

        let data: Data
        let response: URLResponse
        do {
            (data, response) = try await session.data(for: request)
        } catch {
            throw YFinanceError.transport(error)
        }

        guard let httpResponse = response as? HTTPURLResponse else {
            throw YFinanceError.missingData("Expected HTTPURLResponse while fetching Yahoo crumb")
        }
        if httpResponse.statusCode == 429 {
            throw Self.rateLimitError(httpResponse)
        }
        guard (200...299).contains(httpResponse.statusCode) else {
            throw YFinanceError.httpStatus(httpResponse.statusCode)
        }

        let crumbText = String(decoding: data, as: UTF8.self)
            .trimmingCharacters(in: .whitespacesAndNewlines)

        if crumbText.lowercased().contains("too many requests") {
            throw Self.rateLimitError(httpResponse)
        }
        guard isPlausibleCrumb(crumbText) else {
            return nil
        }
        return crumbText
    }

    private static func rateLimitError(_ response: HTTPURLResponse) -> YFinanceError {
        if let retryAfter = YFRetryAfterParser.parse(response.value(forHTTPHeaderField: "Retry-After")) {
            return .rateLimited(retryAfter: retryAfter)
        }
        return .httpStatus(429)
    }

    // An omitted or invalid timeout uses the previous 10-second default.
    func effectiveRequestTimeout(_ requested: TimeInterval?) -> TimeInterval {
        guard let requested, requested.isFinite, requested > 0 else {
            return defaultRequestTimeout
        }
        return requested
    }

    private func baseRequest(url: URL, timeout: TimeInterval) -> URLRequest {
        var request = URLRequest(url: url)
        request.httpShouldHandleCookies = true
        request.timeoutInterval = timeout
        request.setValue(userAgent, forHTTPHeaderField: "User-Agent")
        request.setValue("en-US,en;q=0.9", forHTTPHeaderField: "Accept-Language")
        return request
    }

    private func isPlausibleCrumb(_ value: String) -> Bool {
        guard !value.isEmpty, value.count <= 256 else {
            return false
        }

        let lowercased = value.lowercased()
        if lowercased.contains("<html") ||
            lowercased.contains("too many requests") ||
            lowercased.contains("edge:") ||
            lowercased.contains("unauthorized") ||
            lowercased.contains("invalid cookie") ||
            lowercased.contains("invalid crumb") ||
            value.hasPrefix("{") ||
            value.hasPrefix("[") {
            return false
        }

        return true
    }

    private func inputValue(named name: String, in html: String) -> String? {
        let inputPattern = #"<input\b[^>]*>"#
        guard let inputRegex = try? NSRegularExpression(pattern: inputPattern, options: [.caseInsensitive]) else {
            return nil
        }

        let fullRange = NSRange(html.startIndex..<html.endIndex, in: html)
        for match in inputRegex.matches(in: html, range: fullRange) {
            guard let range = Range(match.range, in: html) else { continue }
            let tag = String(html[range])
            guard attribute("name", in: tag)?.caseInsensitiveCompare(name) == .orderedSame else {
                continue
            }
            return attribute("value", in: tag).map(decodeHTMLEntities)
        }
        return nil
    }

    private func attribute(_ name: String, in tag: String) -> String? {
        let escaped = NSRegularExpression.escapedPattern(for: name)
        let pattern = #"\b"# + escaped + #"\s*=\s*([\"'])(.*?)\1"#
        guard let regex = try? NSRegularExpression(pattern: pattern, options: [.caseInsensitive]) else {
            return nil
        }
        let range = NSRange(tag.startIndex..<tag.endIndex, in: tag)
        guard let match = regex.firstMatch(in: tag, range: range),
              match.numberOfRanges >= 3,
              let valueRange = Range(match.range(at: 2), in: tag) else {
            return nil
        }
        return String(tag[valueRange])
    }

    private func decodeHTMLEntities(_ value: String) -> String {
        value
            .replacingOccurrences(of: "&amp;", with: "&")
            .replacingOccurrences(of: "&quot;", with: "\"")
            .replacingOccurrences(of: "&#39;", with: "'")
            .replacingOccurrences(of: "&lt;", with: "<")
            .replacingOccurrences(of: "&gt;", with: ">")
    }

    private func clearLegacyPersistedCrumbIfNeeded(force: Bool = false) async {
        guard force || !clearedLegacyCache else {
            return
        }
        clearedLegacyCache = true

        // Older versions persisted a crumb independently from URLSession cookies.
        // Purge those keys so a stale session-bound crumb cannot be resurrected.
        await YFCacheStores.crumb.set(nil, for: "crumb")
        await YFCacheStores.crumb.set(nil, for: "fetchedAt")
    }
}
