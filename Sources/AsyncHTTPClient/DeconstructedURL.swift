//===----------------------------------------------------------------------===//
//
// This source file is part of the AsyncHTTPClient open source project
//
// Copyright (c) 2021 Apple Inc. and the AsyncHTTPClient project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
// See CONTRIBUTORS.txt for the list of AsyncHTTPClient project authors
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

#if canImport(FoundationEssentials)
import struct FoundationEssentials.URL
#else
import struct Foundation.URL
#endif

@usableFromInline
struct DeconstructedURL: Sendable {
    var scheme: Scheme
    var connectionTarget: ConnectionTarget
    var uri: String

    init(
        scheme: Scheme,
        connectionTarget: ConnectionTarget,
        uri: String
    ) {
        self.scheme = scheme
        self.connectionTarget = connectionTarget
        self.uri = uri
    }
}

extension DeconstructedURL {
    init(url: String) throws {
        guard let url = URL(string: url) else {
            throw HTTPClientError.invalidURL
        }
        try self.init(url: url)
    }

    @usableFromInline
    init(url: URL) throws {
        guard let schemeString = url.scheme else {
            throw HTTPClientError.emptyScheme
        }
        guard let scheme = Scheme(rawValue: schemeString.lowercased()) else {
            throw HTTPClientError.unsupportedScheme(schemeString)
        }

        switch scheme {
        case .http, .https:
            #if !canImport(Darwin)
            guard let urlHost = url.host, !urlHost.isEmpty else {
                throw HTTPClientError.emptyHost
            }
            let host = urlHost.trimIPv6Brackets()
            #else
            guard let host = url.host, !host.isEmpty else {
                throw HTTPClientError.emptyHost
            }
            #endif
            // `URL` accepts a port that does not fit in 16 bits. NIO's `SocketAddress(ipAddress:port:)`
            // traps on it, so it must be rejected before the address is built. A `Location` header of
            // a response can carry such a port. If the port does not even fit in an `Int`, `url.port` is
            // nil, which must not be taken for "no port": the request would go to the default port.
            if url.port == nil && url.hasPortInAuthority {
                throw HTTPClientError.invalidURL
            }
            let port = url.port ?? scheme.defaultPort
            guard (0...Int(UInt16.max)).contains(port) else {
                throw HTTPClientError.invalidURL
            }
            self.init(
                scheme: scheme,
                connectionTarget: .init(remoteHost: host, port: port),
                uri: url.uri
            )

        case .httpUnix, .httpsUnix:
            guard let socketPath = url.host, !socketPath.isEmpty else {
                throw HTTPClientError.missingSocketPath
            }
            self.init(
                scheme: scheme,
                connectionTarget: .unixSocket(path: socketPath),
                uri: url.uri
            )

        case .unix:
            let socketPath = url.baseURL?.path ?? url.path
            let uri = url.baseURL != nil ? url.uri : "/"
            guard !socketPath.isEmpty else {
                throw HTTPClientError.missingSocketPath
            }
            self.init(
                scheme: scheme,
                connectionTarget: .unixSocket(path: socketPath),
                uri: uri
            )
        }
    }
}

extension URL {
    /// Whether the authority of the URL has a port, whatever `port` says. A port that does not fit in an `Int`
    /// makes `port` nil. An empty port (`http://host:/`) is no port.
    var hasPortInAuthority: Bool {
        let utf8 = self.absoluteString.utf8
        guard let schemeEnd = utf8.firstIndex(of: UInt8(ascii: ":")),
            utf8[schemeEnd...].starts(with: "://".utf8)
        else {
            return false
        }

        // The authority ends at the start of the path, the query or the fragment.
        var authority = utf8[utf8.index(schemeEnd, offsetBy: 3)...].prefix {
            $0 != UInt8(ascii: "/") && $0 != UInt8(ascii: "?") && $0 != UInt8(ascii: "#")
        }
        if let userInfoEnd = authority.lastIndex(of: UInt8(ascii: "@")) {
            authority = authority[authority.index(after: userInfoEnd)...]
        }
        if authority.first == UInt8(ascii: "[") {
            // An IPv6 literal. Its colons are not the port separator, the one after the bracket is.
            guard let hostEnd = authority.firstIndex(of: UInt8(ascii: "]")) else {
                return false
            }
            authority = authority[authority.index(after: hostEnd)...]
        } else if let portStart = authority.lastIndex(of: UInt8(ascii: ":")) {
            authority = authority[portStart...]
        } else {
            return false
        }
        return authority.first == UInt8(ascii: ":") && authority.count > 1
    }
}

#if !canImport(Darwin)
extension String {
    @inlinable internal func trimIPv6Brackets() -> String {
        var utf8View = self.utf8[...]

        var modified = false
        if utf8View.first == UInt8(ascii: "[") {
            utf8View = utf8View.dropFirst()
            modified = true
        }
        if utf8View.last == UInt8(ascii: "]") {
            utf8View = utf8View.dropLast()
            modified = true
        }

        if modified {
            return String(Substring(utf8View))
        }
        return self
    }
}
#endif
