use crate::{app::App, error::Error, Result};
use anyhow::anyhow;
use axum::{extract::State, Json};
use axum_extra::{
    headers::{authorization::Bearer, Authorization},
    TypedHeader,
};
use schemars::JsonSchema;
use serde::Serialize;
use twitch_api::twitch_oauth2::{
    tokens::errors::ValidationError, AccessToken, ClientId, ValidatedToken,
};

#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct OptoutConfig {
    /// Twitch client id to sign in with
    pub client_id: String,
}

#[derive(Serialize, JsonSchema)]
pub struct OptedOutUser {
    pub id: String,
    pub login: String,
}

pub async fn config(app: State<App>) -> Json<OptoutConfig> {
    Json(OptoutConfig {
        client_id: app.config.client_id.clone(),
    })
}

/// The token only proves who is asking: it is checked with Twitch, and never stored or logged.
pub async fn optout_with_twitch(
    app: State<App>,
    TypedHeader(Authorization(bearer)): TypedHeader<Authorization<Bearer>>,
) -> Result<Json<OptedOutUser>> {
    let token = AccessToken::from(bearer.token())
        .validate_token(&app.helix_client)
        .await
        .map_err(|err| match err {
            ValidationError::NotAuthorized => {
                Error::Unauthorized("Twitch did not accept this sign in")
            }
            err => anyhow!("Could not validate a Twitch token: {err}").into(),
        })?;

    let user = token_user(token, &app.config.client_id)?;
    app.optout_user(&user.id).await?;

    Ok(Json(user))
}

/// Only tokens made for our own client id count, or any other app that a user signed in to could
/// use the token it got to opt them out.
fn token_user(token: ValidatedToken, client_id: &str) -> Result<OptedOutUser> {
    if token.client_id != ClientId::from(client_id) {
        return Err(Error::Unauthorized("This sign in is for another app"));
    }

    // App access tokens have no user
    match (token.user_id, token.login) {
        (Some(id), Some(login)) => Ok(OptedOutUser {
            id: id.to_string(),
            login: login.to_string(),
        }),
        _ => Err(Error::Unauthorized("This sign in has no user")),
    }
}

#[cfg(test)]
mod tests {
    use super::token_user;
    use twitch_api::twitch_oauth2::ValidatedToken;

    fn token(json: serde_json::Value) -> ValidatedToken {
        serde_json::from_value(json).unwrap()
    }

    #[test]
    fn takes_the_user_of_our_own_token() {
        let token = token(serde_json::json!({
            "client_id": "ours", "login": "ryanpotat", "user_id": "457260003", "scopes": [], "expires_in": 5000
        }));
        let user = token_user(token, "ours").unwrap();
        assert_eq!(
            (user.id.as_str(), user.login.as_str()),
            ("457260003", "ryanpotat")
        );
    }

    #[test]
    fn rejects_a_token_of_another_app() {
        let token = token(serde_json::json!({
            "client_id": "theirs", "login": "ryanpotat", "user_id": "457260003", "scopes": [], "expires_in": 5000
        }));
        assert!(token_user(token, "ours").is_err());
    }

    #[test]
    fn rejects_an_app_token() {
        let token = token(serde_json::json!({
            "client_id": "ours", "scopes": null, "expires_in": 5000
        }));
        assert!(token_user(token, "ours").is_err());
    }
}
