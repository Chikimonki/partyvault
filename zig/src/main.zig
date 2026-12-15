const std = @import("std");
const crypto = std.crypto;
const fmt = std.fmt;
const mem = std.mem;
const io = std.io;
const json = std.json;

// =====================================================
// PartyVault Cryptographic Identity Core
//
// Provides:
//   - Deterministic party fingerprinting (BLAKE3)
//   - Ed25519 keypair generation for identity attestation
//   - Identity attestation signing & verification
//   - Party record hashing for deduplication detection
// =====================================================
const PartyIdentity = struct {
    party_id: []const u8,
    legal_name: []const u8,
    country: []const u8,
    lei: []const u8,
    entity_type: []const u8,
    fingerprint: [64]u8 = undefined,
    attestation_signature: ?[128]u8 = null,
    trust_score: f64 = 0.0,
};

const AttestationResult = struct {
    party_id: []const u8,
    fingerprint: [64]u8,
    signature: [128]u8,
    public_key: [64]u8,
    timestamp_unix: i64,
    trust_score: f64,
};

// --- Hex helpers (module level) ---
fn hexChar(c: u8) ?u8 {
    return switch (c) {
        '0'...'9' => c - '0',
        'a'...'f' => c - 'a' + 10,
        'A'...'F' => c - 'A' + 10,
        else => null,
    };
}

fn hexEncode(comptime N: usize, bytes: [N]u8, out: *[N * 2]u8) void {
    const hex = "0123456789abcdef";
    for (bytes, 0..) |b, i| {
        out[i * 2] = hex[b >> 4];
        out[i * 2 + 1] = hex[b & 0x0f];
    }
}

fn hexDecode(comptime N: usize, hex_str: []const u8) ![N]u8 {
    if (hex_str.len != N * 2) return error.InvalidHexLength;
    var out: [N]u8 = undefined;
    for (0..N) |i| {
        const hi = hexChar(hex_str[i * 2]) orelse return error.InvalidHex;
        const lo = hexChar(hex_str[i * 2 + 1]) orelse return error.InvalidHex;
        out[i] = (hi << 4) | lo;
    }
    return out;
}

/// Generate a deterministic fingerprint for a party record
fn generateFingerprint(
    legal_name: []const u8,
    country: []const u8,
    lei: []const u8,
    entity_type: []const u8,
) [32]u8 {
    var hasher = crypto.hash.Blake3.init(.{});
    hasher.update(legal_name);
    hasher.update("|");
    hasher.update(country);
    hasher.update("|");
    hasher.update(lei);
    hasher.update("|");
    hasher.update(entity_type);
    var out: [32]u8 = undefined;
    hasher.final(&out);
    return out;
}

fn validateLEI(lei: []const u8) bool {
    if (lei.len != 20) return false;
    for (lei) |c| {
        if (!std.ascii.isAlphanumeric(c)) return false;
    }
    return true;
}

fn validateCountryCode(code: []const u8) bool {
    if (code.len != 2) return false;
    for (code) |c| {
        if (!std.ascii.isUpper(c)) return false;
    }
    return true;
}

fn calculateTrustScore(
    legal_name: []const u8,
    country: []const u8,
    lei: []const u8,
    entity_type: []const u8,
    status: []const u8,
) f64 {
    var score: f64 = 0.0;
    const max_score: f64 = 100.0;

    if (legal_name.len > 2) {
        score += 20.0;
    }
    if (legal_name.len > 5) {
        score += 5.0;
    }
    if (validateCountryCode(country)) {
        score += 15.0;
    }
    if (validateLEI(lei)) {
        score += 25.0;
    } else if (lei.len > 0) {
        score += 5.0;
    }
    if (entity_type.len > 0) {
        score += 15.0;
    }
    if (mem.eql(u8, status, "ACTIVE")) {
        score += 20.0;
    } else if (mem.eql(u8, status, "SUSPENDED")) {
        score += 5.0;
    }

    return @min(score, max_score);
}

/// Process a single CSV line (helper — not currently called from main)
fn processPartyLine(
    line: []const u8,
    stdout: anytype,
    line_num: usize,
) !void {
    var fields: [14][]const u8 = .{""} ** 14;
    var field_count: usize = 0;
    var start: usize = 0;
    var in_quotes = false;

    for (line, 0..) |c, i| {
        if (c == '"') {
            in_quotes = !in_quotes;
        } else if (c == ',' and !in_quotes) {
            if (field_count < 14) {
                fields[field_count] = line[start..i];
                field_count += 1;
            }
            start = i + 1;
        }
    }
    if (field_count < 14) {
        fields[field_count] = line[start..];
        field_count += 1;
    }

    if (field_count < 6) return;

    const party_id = fields[0];
    const legal_name = fields[1];
    const country = fields[2];
    const lei = fields[3];
    const entity_type = fields[4];
    const status = if (field_count > 5) fields[5] else "";

    if (legal_name.len == 0 and country.len == 0) {
        try stdout.print("SKIP|{s}|EMPTY_RECORD|line={d}\n", .{ party_id, line_num });
        return;
    }

    const hash = generateFingerprint(legal_name, country, lei, entity_type);

    var fingerprint_hex: [64]u8 = undefined;
    hexEncode(32, hash, &fingerprint_hex);

    const trust_score = calculateTrustScore(legal_name, country, lei, entity_type, status);

    const lei_valid = if (field_count > 10) std.mem.eql(u8, fields[10], "1") else validateLEI(lei);
    const country_valid = if (field_count > 13) std.mem.eql(u8, fields[13], "1") else validateCountryCode(country);

    try stdout.print(
        "IDENTITY|{s}|{s}|{s}|{s}|{s}|{s}|lei_valid={s}|country_valid={s}|trust={d:.1}\n",
        .{
            party_id,
            legal_name,
            country,
            fingerprint_hex,
            lei,
            entity_type,
            if (lei_valid) "true" else "false",
            if (country_valid) "true" else "false",
            trust_score,
        },
    );
}

pub fn main() !void {
    const stdout = std.io.getStdOut().writer();

    var args = std.process.args();
    _ = args.skip();
    const mode = args.next() orelse "process";

    if (mem.eql(u8, mode, "keygen")) {
        const keypair_path = "output/keypair.txt";
        const Ed25519 = std.crypto.sign.Ed25519;

        std.fs.cwd().makePath("output") catch {};

        // Try to load an existing seed
        var seed_opt: ?[32]u8 = null;
        if (std.fs.cwd().openFile(keypair_path, .{})) |f| {
            defer f.close();
            var buf: [512]u8 = undefined;
            const n = f.readAll(&buf) catch 0;
            if (n > 0) {
                var lines = std.mem.splitScalar(u8, buf[0..n], '\n');
                while (lines.next()) |line| {
                    if (std.mem.startsWith(u8, line, "SEED:")) {
                        seed_opt = hexDecode(32, line[5..]) catch null;
                    }
                }
            }
        } else |_| {}

        var keypair: Ed25519.KeyPair = undefined;
        if (seed_opt) |seed| {
            keypair = Ed25519.KeyPair.generateDeterministic(seed) catch |err| {
                std.debug.print("[ZIG/CRYPTO] Restore failed: {}\n", .{err});
                std.process.exit(1);
            };
            std.debug.print("[ZIG/CRYPTO] Loaded existing Ed25519 keypair.\n", .{});
        } else {
            std.debug.print("[ZIG/CRYPTO] Generating new Ed25519 keypair...\n", .{});
            var seed: [32]u8 = undefined;
            std.crypto.random.bytes(&seed);
            keypair = Ed25519.KeyPair.generateDeterministic(seed) catch |err| {
                std.debug.print("[ZIG/CRYPTO] Generate failed: {}\n", .{err});
                std.process.exit(1);
            };

            var seed_hex: [64]u8 = undefined;
            var pub_hex: [64]u8 = undefined;
            hexEncode(32, seed, &seed_hex);
            hexEncode(32, keypair.public_key.toBytes(), &pub_hex);

            if (std.fs.cwd().createFile(keypair_path, .{ .truncate = true })) |f| {
                defer f.close();
                try f.writer().print("SEED:{s}\nPUBLIC:{s}\n", .{ seed_hex, pub_hex });
                f.chmod(0o600) catch {};
            } else |err| {
                std.debug.print("[ZIG/CRYPTO] Warning: could not save keypair: {}\n", .{err});
            }
        }

        var pub_hex_out: [64]u8 = undefined;
        hexEncode(32, keypair.public_key.toBytes(), &pub_hex_out);
        try stdout.print("KEYPAIR|public={s}|secret=REDACTED\n", .{pub_hex_out});

    } else if (mem.eql(u8, mode, "version")) {
        try stdout.print("PartyVault Crypto Core v0.1.0 (Zig)\n", .{});

    } else if (mem.eql(u8, mode, "process")) {
        std.debug.print("[ZIG/CRYPTO] Processing party records...\n", .{});
        try stdout.print("# PartyVault Cryptographic Identity Output\n", .{});

        const stdin = std.io.getStdIn();
        var reader = stdin.reader();

        var line_num: usize = 0;

        while (true) {
            var line_buffer: [4096]u8 = undefined;
            const maybe_line = reader.readUntilDelimiterOrEof(&line_buffer, '\n') catch {
                break;
            };
            const line = maybe_line orelse break;
            line_num += 1;

            if (line_num == 1) continue;

            if (line.len == 0) continue;
            const record = if (line[line.len - 1] == '\n') line[0 .. line.len - 1] else line;
            if (record.len == 0) continue;

            var fields: [14][]const u8 = .{""} ** 14;
            var field_count: usize = 0;
            var start: usize = 0;
            for (record, 0..) |c, i| {
                if (c == ',' and field_count < 14) {
                    fields[field_count] = record[start..i];
                    field_count += 1;
                    start = i + 1;
                }
            }
            if (field_count < 14) {
                fields[field_count] = record[start..];
                field_count += 1;
            }
            if (field_count < 6) continue;

            const party_id = fields[0];
            const legal_name = fields[1];
            const country = fields[2];
            const lei = fields[3];
            const entity_type = fields[4];
            const status = if (field_count > 6) fields[6] else "";

            if (legal_name.len == 0 and country.len == 0) continue;

            var hasher = crypto.hash.Blake3.init(.{});
            hasher.update(legal_name);
            hasher.update("|");
            hasher.update(country);
            hasher.update("|");
            hasher.update(lei);
            hasher.update("|");
            hasher.update(entity_type);
            var hash_bytes: [32]u8 = undefined;
            hasher.final(&hash_bytes);

            var lei_valid = false;
            if (lei.len == 20) {
                lei_valid = true;
                for (lei) |c| {
                    if (!std.ascii.isAlphanumeric(c)) {
                        lei_valid = false;
                        break;
                    }
                }
            }
            var country_valid = false;
            if (country.len == 2) {
                country_valid = true;
                for (country) |c| {
                    if (!std.ascii.isUpper(c)) {
                        country_valid = false;
                        break;
                    }
                }
            }

            var trust: f64 = 0;
            if (legal_name.len > 2) trust += 20;
            if (legal_name.len > 5) trust += 5;
            if (country_valid) trust += 15;
            if (lei_valid) trust += 25;
            if (entity_type.len > 0) trust += 15;
            if (mem.eql(u8, status, "ACTIVE")) {
                trust += 20;
            } else if (mem.eql(u8, status, "SUSPENDED")) {
                trust += 5;
            }

            try stdout.print("IDENTITY|{s}|{s}|{s}|", .{ party_id, legal_name, country });
            for (hash_bytes) |b| {
                try stdout.print("{x:0>2}", .{b});
            }
            try stdout.print("|{s}|{s}|lei_valid={s}|country_valid={s}|trust={d:.0}\n", .{
                lei,
                entity_type,
                if (lei_valid) "true" else "false",
                if (country_valid) "true" else "false",
                trust,
            });
        }

        std.debug.print("[ZIG/CRYPTO] Processed {d} lines.\n", .{line_num});

    } else if (mem.eql(u8, mode, "sign")) {
        const keypair_path = "output/keypair.txt";
        const Ed25519 = std.crypto.sign.Ed25519;

        const stdin = std.io.getStdIn();
        var msg_buf: [4096]u8 = undefined;
        const msg_len = stdin.readAll(&msg_buf) catch 0;
        const message = msg_buf[0..msg_len];

        var seed_opt: ?[32]u8 = null;
        if (std.fs.cwd().openFile(keypair_path, .{})) |f| {
            defer f.close();
            var buf: [512]u8 = undefined;
            const n = f.readAll(&buf) catch 0;
            if (n > 0) {
                var lines = std.mem.splitScalar(u8, buf[0..n], '\n');
                while (lines.next()) |line| {
                    if (std.mem.startsWith(u8, line, "SEED:")) {
                        seed_opt = hexDecode(32, line[5..]) catch null;
                    }
                }
            }
        } else |_| {}

        const seed = seed_opt orelse {
            std.debug.print("Error: no keypair found. Run 'keygen' first.\n", .{});
            std.process.exit(1);
        };
        const keypair = Ed25519.KeyPair.generateDeterministic(seed) catch |err| {
            std.debug.print("Error: keypair restore failed: {}\n", .{err});
            std.process.exit(1);
        };
        const sig = keypair.sign(message, null) catch |err| {
            std.debug.print("Error: sign failed: {}\n", .{err});
            std.process.exit(1);
        };

        var sig_hex: [128]u8 = undefined;
        hexEncode(64, sig.toBytes(), &sig_hex);
        try stdout.print("SIGNATURE|{s}\n", .{sig_hex});

    } else if (mem.eql(u8, mode, "verify")) {
        const pub_hex = args.next() orelse {
            std.debug.print("Usage: verify <pub_hex> <sig_hex>  (message from stdin)\n", .{});
            std.process.exit(1);
        };
        const sig_hex = args.next() orelse {
            std.debug.print("Usage: verify <pub_hex> <sig_hex>  (message from stdin)\n", .{});
            std.process.exit(1);
        };

        const stdin = std.io.getStdIn();
        var msg_buf: [4096]u8 = undefined;
        const msg_len = stdin.readAll(&msg_buf) catch 0;
        const message = msg_buf[0..msg_len];

        const Ed25519 = std.crypto.sign.Ed25519;
        const pub_bytes = hexDecode(32, pub_hex) catch {
            std.debug.print("Error: invalid public key hex\n", .{});
            std.process.exit(2);
        };
        const sig_bytes = hexDecode(64, sig_hex) catch {
            std.debug.print("Error: invalid signature hex\n", .{});
            std.process.exit(2);
        };

        const pub_key = Ed25519.PublicKey.fromBytes(pub_bytes) catch {
            std.debug.print("Error: invalid public key\n", .{});
            std.process.exit(2);
        };
        const sig = Ed25519.Signature.fromBytes(sig_bytes);

        sig.verify(message, pub_key) catch {
            try stdout.print("VERIFY|FAIL\n", .{});
            std.process.exit(1);
        };
        try stdout.print("VERIFY|OK\n", .{});

    } else {
        std.debug.print("Usage: partyvault-crypto [process|keygen|version|sign|verify]\n", .{});
        std.process.exit(1);
    }
}
