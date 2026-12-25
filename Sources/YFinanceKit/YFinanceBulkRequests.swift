import Foundation

/// Per-symbol successes and failures for bounded best-effort bulk operations.
public struct YFMultiSymbolResult<Value: Sendable>: Sendable {
    public let values: [String: Value]
    public let failures: [String: YFMultiInfoFailure]

    public var isComplete: Bool { failures.isEmpty }
    public var succeededSymbols: [String] { values.keys.sorted() }
    public var failedSymbols: [String] { failures.keys.sorted() }
}

enum YFBulkRequests {
    /// Schedule only a rolling window of work. Unlike an unbounded task group,
    /// this does not create one suspended task per requested ticker.
    static func run<Value: Sendable>(
        symbols: [String],
        maxConcurrentRequests: Int,
        failFast: Bool,
        operation: @escaping @Sendable (String) async throws -> Value
    ) async throws -> [String: Result<Value, Error>] {
        var seen: Set<String> = []
        let unique = symbols.filter { seen.insert($0).inserted }
        let limit = min(unique.count, max(1, maxConcurrentRequests))
        let fetch: @Sendable (String) async throws -> (String, Result<Value, Error>) = { symbol in
            try Task.checkCancellation()
            do {
                let value = try await operation(symbol)
                try Task.checkCancellation()
                return (symbol, .success(value))
            } catch {
                if Task.isCancelled || YFinanceErrorClassifier.isCancellation(error) {
                    throw CancellationError()
                }
                if failFast { throw error }
                return (symbol, .failure(error))
            }
        }

        return try await withThrowingTaskGroup(of: (String, Result<Value, Error>).self) { group in
            var next = 0
            for _ in 0..<limit {
                let symbol = unique[next]
                next += 1
                group.addTask { try await fetch(symbol) }
            }

            var results: [String: Result<Value, Error>] = [:]
            results.reserveCapacity(unique.count)
            while let (symbol, result) = try await group.next() {
                try Task.checkCancellation()
                results[symbol] = result
                if next < unique.count {
                    let pendingSymbol = unique[next]
                    next += 1
                    group.addTask { try await fetch(pendingSymbol) }
                }
            }
            try Task.checkCancellation()
            return results
        }
    }

    static func strictValues<Value: Sendable>(
        symbols: [String],
        maxConcurrentRequests: Int,
        operation: @escaping @Sendable (String) async throws -> Value
    ) async throws -> [String: Value] {
        let results = try await run(
            symbols: symbols, maxConcurrentRequests: maxConcurrentRequests,
            failFast: true, operation: operation
        )
        return try results.mapValues { try $0.get() }
    }

    static func bestEffort<Value: Sendable>(
        symbols: [String],
        endpoint: String,
        maxConcurrentRequests: Int,
        operation: @escaping @Sendable (String) async throws -> Value
    ) async throws -> YFMultiSymbolResult<Value> {
        let coordinator = YFRequestCoordinator(policy: YFRequestPolicy(maxConcurrentRequests: maxConcurrentRequests))
        let results = try await run(symbols: symbols, maxConcurrentRequests: maxConcurrentRequests, failFast: false) { symbol in
            try await coordinator.execute(endpoint: endpoint, resource: symbol) {
                try await operation(symbol)
            }
        }

        var values: [String: Value] = [:]
        var failures: [String: YFMultiInfoFailure] = [:]
        for (symbol, result) in results {
            switch result {
            case .success(let value):
                values[symbol] = value
            case .failure(let error):
                failures[symbol] = YFMultiInfoFailure(
                    symbol: symbol, kind: YFinanceErrorClassifier.kind(of: error),
                    message: error.localizedDescription
                )
            }
        }
        return YFMultiSymbolResult(values: values, failures: failures)
    }
}
