export enum LogLevel {
    DEBUG = 0,
    INFO = 1,
    WARN = 2,
    ERROR = 3,
    NONE = 4
}

const URL_PATTERN = /\bhttps?:\/\/[^\s"'`()<>[\]]+/gi;

// Generic path segments and ordinary query values need a length floor so
// noise words ('v2', 'rpc', 'plain') are not redacted; explicit credential
// slots (userinfo, values of credential-like query keys) are collected at
// near-any length — a configured short token still leaks otherwise. Length 1
// is exempt even there: redacting a single char destroys all output.
const MIN_GENERIC_LEN = 6;
const MIN_CRED_LEN = 2;
const CREDENTIAL_QUERY_KEYS = new Set([
    'key', 'apikey', 'api_key', 'api-key', 'token', 'access_token', 'auth',
    'authorization', 'secret', 'password', 'passwd', 'private', 'credential',
    'signature', 'sig', 'bearer',
]);

// Credential-shaped material inside one configured URL: userinfo parts,
// path segments and query values — providers (Alchemy/Infura/QuickNode)
// commonly embed API keys there.
function addSecretCandidate(out: Set<string>, s: string, minLen: number): void {
    if (s.length >= minLen) out.add(s);
    try {
        const d = decodeURIComponent(s);
        if (d !== s && d.length >= minLen) out.add(d);
    } catch { /* not encodable */ }
}

/**
 * Collects credential-like fragments from configured upstream URLs so they
 * can be redacted even when a provider echoes them bare (without the full
 * URL) in an error message. Config validation guarantees URL parseability.
 */
export function collectSecrets(urls: readonly (string | undefined)[]): string[] {
    const out = new Set<string>();
    for (const u of urls) {
        if (!u) continue;
        try {
            const url = new URL(u);
            for (const seg of url.pathname.split('/')) addSecretCandidate(out, seg, MIN_GENERIC_LEN);
            if (url.username) addSecretCandidate(out, url.username, MIN_CRED_LEN);
            if (url.password) addSecretCandidate(out, url.password, MIN_CRED_LEN);
            if (url.username && url.password) addSecretCandidate(out, `${url.username}:${url.password}`, MIN_CRED_LEN);
            url.searchParams.forEach((v, k) =>
                addSecretCandidate(out, v, CREDENTIAL_QUERY_KEYS.has(k.toLowerCase()) ? MIN_CRED_LEN : MIN_GENERIC_LEN));
        } catch { /* unparseable URLs are rejected upstream */ }
    }
    // longest first: composite secrets redact before their parts
    return [...out].sort((a, b) => b.length - a.length);
}

/** Replaces known configured-secret fragments wherever they appear in text. */
export function scrubSecrets(text: string, secrets: readonly string[]): string {
    for (const s of secrets) text = text.split(s).join('<redacted>');
    return text;
}

/**
 * Final-sink defense: upstream URLs may embed credentials in userinfo, path or
 * query (e.g. Alchemy keys). Replace any http(s) URL in a log line with its
 * bare origin; unparseable matches are redacted entirely.
 */
export function scrubText(text: string): string {
    return text.replace(URL_PATTERN, (match) => {
        try {
            return new URL(match).origin;
        } catch {
            return '<redacted-url>';
        }
    });
}

/** Safe single-line rendering of a thrown/rejected value for logs. */
export function describeError(e: unknown): string {
    if (e instanceof Error) {
        return scrubText(`${e.name}: ${e.message}`);
    }
    return scrubText(String(e));
}

export class Logger {
    private level: LogLevel;
    private secrets: string[] = [];

    /** Registers configured upstream URLs; their credential fragments are
     *  redacted from every log line even when echoed bare (no URL prefix). */
    addSecretUrls(urls: readonly (string | undefined)[]): void {
        this.secrets = this.secrets.concat(collectSecrets(urls));
    }

    constructor(levelStr: string = "info") {
        switch (levelStr.toLowerCase()) {
            case "debug": this.level = LogLevel.DEBUG; break;
            case "info": this.level = LogLevel.INFO; break;
            case "warn": this.level = LogLevel.WARN; break;
            case "error": this.level = LogLevel.ERROR; break;
            case "none": this.level = LogLevel.NONE; break;
            default: this.level = LogLevel.INFO;
        }
    }

    private formatMsg(level: string, msg: string): string {
        return `[${new Date().toISOString()}] [${level}] ${scrubSecrets(scrubText(msg), this.secrets)}`;
    }

    public debug(msg: string) {
        if (this.level <= LogLevel.DEBUG) {
            console.debug(this.formatMsg("DEBUG", msg));
        }
    }

    public info(msg: string) {
        if (this.level <= LogLevel.INFO) {
            console.log(this.formatMsg("INFO", msg));
        }
    }

    public warn(msg: string) {
        if (this.level <= LogLevel.WARN) {
            console.warn(this.formatMsg("WARN", msg));
        }
    }

    public error(msg: string) {
        if (this.level <= LogLevel.ERROR) {
            console.error(this.formatMsg("ERROR", msg));
        }
    }
}
