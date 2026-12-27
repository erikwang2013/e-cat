// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use http::{Request, StatusCode};
use security_rust::Scanner;

pub use security_rust::{AttackCategory, DetectionResult, ScannerBuilder, Severity};

mod layer;
pub use layer::{SecurityBodyLayer, SecurityBodyService, SecurityLayer, SecurityService};

/// 默认拦截的低误报 attack_type 集合。其余检测（如 ssrf、command_injection）
/// 仍记录日志，但默认不拦截，避免误伤 JSON 里的内网 IP、markdown 反引号等。
pub const DEFAULT_BLOCKED_ATTACK_TYPES: &[&str] = &["sql_injection", "xss", "path_traversal"];

#[derive(Debug, thiserror::Error)]
pub enum SecurityError {
    #[error("attack blocked: {0}")]
    AttackBlocked(String),
    /// 请求体超过 body_limit 上限（读体阶段即拒绝，不进入扫描）。
    #[error("request body too large")]
    BodyTooLarge,
    #[error("inner error: {0}")]
    Inner(#[from] Box<dyn std::error::Error + Send + Sync>),
}

impl SecurityError {
    pub fn to_http_status(&self) -> StatusCode {
        match self {
            Self::AttackBlocked(_) => StatusCode::FORBIDDEN,
            Self::BodyTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Self::Inner(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

/// 拦截结果映射为 HTTP 响应：攻击拦截为 403，请求体超限为 413，内部
/// 错误为 500。内部错误的原始信息只进日志，响应体保持通用文案，避免
/// 把内部错误细节（文件路径、SQL、堆栈）泄露给客户端。
impl axum::response::IntoResponse for SecurityError {
    fn into_response(self) -> axum::response::Response {
        let status = self.to_http_status();
        let body = match &self {
            Self::AttackBlocked(types) => {
                format!(r#"{{"error":"attack blocked","types":"{types}"}}"#)
            }
            Self::BodyTooLarge => r#"{"error":"request body too large"}"#.to_string(),
            Self::Inner(e) => {
                tracing::error!(error = %e, "security middleware internal error");
                r#"{"error":"internal server error"}"#.to_string()
            }
        };
        (status, body).into_response()
    }
}

/// Wraps `security_rust::Scanner` with convenient constructors.
pub struct SecurityScanner {
    scanner: Scanner,
    blocked_attack_types: Vec<String>,
}

impl SecurityScanner {
    /// Create scanner with default detector configuration.
    pub fn new() -> Self {
        Self {
            scanner: Scanner::default(),
            blocked_attack_types: DEFAULT_BLOCKED_ATTACK_TYPES
                .iter()
                .map(|s| s.to_string())
                .collect(),
        }
    }

    /// 配置拦截的 attack_type 集合（仍要求 High/Critical 严重级别）。
    pub fn blocked_attack_types<I, S>(mut self, types: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.blocked_attack_types = types.into_iter().map(Into::into).collect();
        self
    }

    pub(crate) fn blocked_types(&self) -> &[String] {
        &self.blocked_attack_types
    }

    /// Scan a single string through all detectors.
    pub fn scan(&self, input: &str) -> Vec<DetectionResult> {
        self.scanner.scan(input)
    }

    /// Scan multiple request parts (path, headers, body, etc.).
    /// 每段先做编码归一化（percent/plus/unicode）再扫描，避免编码绕过。
    pub fn scan_parts(&self, parts: &[&str]) -> Vec<DetectionResult> {
        let mut results = Vec::with_capacity(parts.len() * 2);
        for part in parts {
            results.extend(self.scan_normalized(part));
        }
        results
    }

    /// Scan request body bytes: lossy UTF-8 + 编码归一化后再扫描，
    /// 避免非法 UTF-8 / form-urlencoded / JSON \uXXXX 绕过检测。
    pub fn scan_body(&self, body: &[u8]) -> Vec<DetectionResult> {
        let raw = String::from_utf8_lossy(body).into_owned();
        self.scan_normalized(&raw)
    }

    fn scan_normalized(&self, input: &str) -> Vec<DetectionResult> {
        let mut results = self.scanner.scan(input);
        // 百分号解码（最多 2 轮）+ '+' -> 空格（form-urlencoded）。
        let mut form = input.to_string();
        for _ in 0..2 {
            let next = percent_decode(&form).replace('+', " ");
            if next == form {
                break;
            }
            form = next;
        }
        if form != input {
            results.extend(self.scanner.scan(&form));
        }
        // JSON \uXXXX 转义解码。
        let unicode = decode_unicode_escapes(input);
        if unicode != input {
            results.extend(self.scanner.scan(&unicode));
        }
        // 组合编码：form 解码后再解 \uXXXX。
        if form != input {
            let both = decode_unicode_escapes(&form);
            if both != form && both != unicode {
                results.extend(self.scanner.scan(&both));
            }
        }
        results
    }
}

impl Default for SecurityScanner {
    fn default() -> Self {
        Self::new()
    }
}

/// Logs detections and returns a blocking error when a High/Critical attack
/// in the configured `blocked_types` was found. Shared by both middlewares.
fn evaluate(results: &[DetectionResult], blocked_types: &[String]) -> Option<SecurityError> {
    let mut blocked: Vec<String> = Vec::new();
    for r in results {
        tracing::warn!(
            attack_type = %r.attack_type,
            category = ?r.category,
            severity = ?r.severity,
            matched = %r.matched_pattern,
            "attack detected"
        );
        // 仍要求 High/Critical 严重级别；类别默认只拦截低误报集合。
        if matches!(r.severity, Severity::High | Severity::Critical)
            && blocked_types.iter().any(|t| t == &r.attack_type)
        {
            blocked.push(r.attack_type.clone());
        }
    }
    if blocked.is_empty() {
        return None;
    }
    blocked.sort();
    blocked.dedup();
    Some(SecurityError::AttackBlocked(blocked.join(", ")))
}

/// 百分号解码，仅用于扫描检测；原始 URI 在响应/日志/转发中保持不变。
/// 无效的 % 序列原样保留，非 UTF-8 解码结果按 replacement 字符处理。
fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(h), Some(l)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push(h * 16 + l);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// 解码 JSON 风格 `\uXXXX` 转义，仅用于扫描检测。
fn decode_unicode_escapes(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\'
            && i + 5 < bytes.len()
            && bytes[i + 1] == b'u'
            && let (Some(a), Some(b), Some(c), Some(d)) = (
                hex_val(bytes[i + 2]),
                hex_val(bytes[i + 3]),
                hex_val(bytes[i + 4]),
                hex_val(bytes[i + 5]),
            )
        {
            let code = u32::from(a) << 12 | u32::from(b) << 8 | u32::from(c) << 4 | u32::from(d);
            if let Some(ch) = char::from_u32(code) {
                out.push(ch);
                i += 6;
                continue;
            }
        }
        // 按字符（而非字节）复制，保证非 ASCII UTF-8 不被截断。
        let ch = s[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// URI 归一化：最多两轮百分号解码 + `+` -> 空格 + `\uXXXX` 解码。
fn normalize_uri(s: &str) -> String {
    let mut cur = s.to_string();
    for _ in 0..2 {
        let next = percent_decode(&cur).replace('+', " ");
        if next == cur {
            break;
        }
        cur = next;
    }
    decode_unicode_escapes(&cur)
}

/// Builds the scan list from URI and headers (shared by both middlewares).
/// URI 先归一化再扫描：编码/双重编码的 SQLi 若不解码会绕过正则。
/// 代理拓扑头（X-Forwarded-For/X-Real-IP/Forwarded 等）由网关重写，携带
/// 内网 IP（如 docker 网关 172.x），SSRF 检测会误伤内网部署，跳过不扫。
/// Authorization 同理：JWT 是本站正常鉴权流量，jwt_attack 规则会误报，
/// 扫描跳过（token 的校验由 JwtAuthLayer 负责）。
fn is_proxy_header(name: &http::header::HeaderName) -> bool {
    matches!(
        name.as_str(),
        "x-forwarded-for"
            | "x-real-ip"
            | "forwarded"
            | "x-forwarded-host"
            | "x-forwarded-proto"
            | "x-forwarded-port"
            | "authorization"
    )
}

fn request_parts<B>(req: &Request<B>) -> Vec<String> {
    let mut parts: Vec<String> = Vec::new();
    parts.push(normalize_uri(&req.uri().to_string()));
    for (name, value) in req.headers() {
        if is_proxy_header(name) {
            continue;
        }
        if let Ok(v) = value.to_str() {
            // 以 "name: value" 形式喂给检测器，Host/Upgrade/Origin 等规则才可能命中。
            parts.push(format!("{name}: {v}"));
        }
    }
    parts
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_regression;
