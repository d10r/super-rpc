export enum LogLevel {
    DEBUG = 0,
    INFO = 1,
    WARN = 2,
    ERROR = 3,
    NONE = 4
}

const URL_PATTERN = /\bhttps?:\/\/[^\s"'`()<>[\]]+/gi;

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
        return `[${new Date().toISOString()}] [${level}] ${scrubText(msg)}`;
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
