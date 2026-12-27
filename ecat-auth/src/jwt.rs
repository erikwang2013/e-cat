// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use super::claims::AuthClaims;
use super::helpers::{error_response, extract_bearer};
use http::{Request, Response, StatusCode};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tower::{Layer, Service};

/// Errors while constructing or operating the JWT auth layer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JwtAuthError {
    /// The shared secret is shorter than 32 bytes, which is too weak for HS256.
    WeakKey,
}

impl std::fmt::Display for JwtAuthError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::WeakKey => write!(f, "JWT secret must be at least 32 bytes for HS256"),
        }
    }
}

impl std::error::Error for JwtAuthError {}

#[derive(Clone)]
pub struct JwtAuthLayer {
    required_claims: Vec<String>,
    header_name: String,
    /// 配置后强制校验 JWT 的 iss（签发者）声明，不匹配即拒绝。
    required_issuer: Option<String>,
    /// 配置后强制校验 JWT 的 aud（受众）声明，不匹配即拒绝。
    required_audience: Option<String>,
    /// 构建一次复用：DecodingKey 持有密钥副本，逐请求重建是纯浪费（P1）。
    decoding_key: Arc<jsonwebtoken::DecodingKey>,
    /// 基准校验配置：每个请求 clone（Validation: Clone），避免重建。
    validation: jsonwebtoken::Validation,
}

impl JwtAuthLayer {
    /// Create a layer for HS256-signed tokens.
    ///
    /// The secret must be at least 32 bytes (the minimum key size HS256
    /// accepts per RFC 7518); shorter keys are rejected with
    /// [`JwtAuthError::WeakKey`].
    pub fn new(secret: impl Into<String>) -> Result<Self, JwtAuthError> {
        let secret = secret.into();
        if secret.len() < 32 {
            return Err(JwtAuthError::WeakKey);
        }
        let secret_bytes = secret.into_bytes();
        let mut validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::HS256);
        // jsonwebtoken 9 默认 validate_aud=true：未配置受众时任何带 aud 的
        // token 都会被拒绝；仅在显式配置 required_audience 时启用校验。
        validation.validate_aud = false;
        Ok(Self {
            decoding_key: Arc::new(jsonwebtoken::DecodingKey::from_secret(&secret_bytes)),
            validation,
            required_claims: vec!["sub".into()],
            header_name: "Authorization".into(),
            required_issuer: None,
            required_audience: None,
        })
    }

    pub fn require_claims(mut self, claims: &[&str]) -> Self {
        self.required_claims = claims.iter().map(|c| c.to_string()).collect();
        self
    }

    /// 强制校验 iss（签发者）声明：缺失或不匹配即拒绝。
    /// 默认不校验 iss，保持向后兼容。
    pub fn required_issuer(mut self, issuer: impl Into<String>) -> Self {
        let issuer = issuer.into();
        self.validation.set_issuer(&[issuer.as_str()]);
        self.required_issuer = Some(issuer);
        self
    }

    /// 强制校验 aud（受众）声明：缺失或不匹配即拒绝。
    /// 默认不校验 aud，保持向后兼容。
    pub fn required_audience(mut self, audience: impl Into<String>) -> Self {
        let audience = audience.into();
        self.validation.validate_aud = true;
        self.validation.set_audience(&[audience.as_str()]);
        self.required_audience = Some(audience);
        self
    }

    pub fn header_name(mut self, name: impl Into<String>) -> Self {
        self.header_name = name.into();
        self
    }
}

impl<S> Layer<S> for JwtAuthLayer {
    type Service = JwtAuthService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        JwtAuthService {
            inner,
            config: Arc::new(self.clone()),
            pending_error: None,
        }
    }
}

#[derive(Clone)]
pub struct JwtAuthService<S> {
    inner: S,
    config: Arc<JwtAuthLayer>,
    pending_error: Option<String>,
}

impl<S, B> Service<Request<B>> for JwtAuthService<S>
where
    S: Service<Request<B>, Response = Response<axum::body::Body>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: std::fmt::Display + Send + 'static,
    B: Send + 'static,
{
    type Response = Response<axum::body::Body>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        match self.inner.poll_ready(cx) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(())),
            Poll::Ready(Err(e)) => {
                // Error 必须是 Infallible 才能挂 axum Router；把内层未就绪
                // 错误记下来，下一次 call 直接返回 500。
                tracing::error!(error = %e, "jwt auth inner service not ready");
                self.pending_error = Some(e.to_string());
                Poll::Ready(Ok(()))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn call(&mut self, req: Request<B>) -> Self::Future {
        let token = extract_bearer(req.headers(), &self.config.header_name);
        let config = Arc::clone(&self.config);
        let mut inner = self.inner.clone();
        let pending_error = self.pending_error.take();

        Box::pin(async move {
            if pending_error.is_some() {
                return Ok(error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    r#"{"error":"internal server error"}"#,
                ));
            }
            let token = match token {
                Some(t) => t,
                None => {
                    return Ok(error_response(
                        StatusCode::UNAUTHORIZED,
                        r#"{"error":"missing authorization token"}"#,
                    ));
                }
            };

            let validation = config.validation.clone();
            let token_data = match jsonwebtoken::decode::<AuthClaims>(
                &token,
                config.decoding_key.as_ref(),
                &validation,
            ) {
                Ok(data) => data,
                Err(e) => {
                    // Distinguish expiry in the logs without leaking
                    // jsonwebtoken internals to clients.
                    let expired =
                        matches!(e.kind(), jsonwebtoken::errors::ErrorKind::ExpiredSignature);
                    tracing::warn!(
                        error = %e,
                        expired,
                        "jwt validation failed"
                    );
                    return Ok(error_response(
                        StatusCode::UNAUTHORIZED,
                        r#"{"error":"invalid token"}"#,
                    ));
                }
            };

            // jsonwebtoken 对非字符串/缺失的 iss/aud 会静默跳过匹配
            // （NotPresent/FailedToParse），这里显式校验声明类型与取值。
            if let Some(expected) = &config.required_issuer {
                let ok = token_data.claims.extra.get("iss").and_then(|v| v.as_str())
                    == Some(expected.as_str());
                if !ok {
                    return Ok(error_response(
                        StatusCode::UNAUTHORIZED,
                        r#"{"error":"invalid token"}"#,
                    ));
                }
            }
            if let Some(expected) = &config.required_audience {
                let ok = match token_data.claims.extra.get("aud") {
                    Some(serde_json::Value::String(s)) => s == expected,
                    Some(serde_json::Value::Array(arr)) => {
                        arr.iter().any(|v| v.as_str() == Some(expected.as_str()))
                    }
                    _ => false,
                };
                if !ok {
                    return Ok(error_response(
                        StatusCode::UNAUTHORIZED,
                        r#"{"error":"invalid token"}"#,
                    ));
                }
            }

            for claim in &config.required_claims {
                let satisfied = match claim.as_str() {
                    "sub" => !token_data.claims.sub.is_empty(),
                    "role" => token_data.claims.role.is_some(),
                    "exp" => token_data.claims.exp.is_some(),
                    "iat" => token_data.claims.iat.is_some(),
                    _ => token_data.claims.extra.contains_key(claim),
                };
                if !satisfied {
                    return Ok(error_response(
                        StatusCode::FORBIDDEN,
                        format!(r#"{{"error":"missing required claim: {claim}"}}"#),
                    ));
                }
            }

            let claims = token_data.claims;
            let mut req = req;
            req.extensions_mut().insert(claims);
            match inner.call(req).await {
                Ok(resp) => Ok(resp),
                Err(e) => {
                    tracing::error!(error = %e, "jwt auth inner service error");
                    Ok(error_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        r#"{"error":"internal server error"}"#,
                    ))
                }
            }
        })
    }
}

#[cfg(test)]
mod tests;
