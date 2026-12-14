use serde::{Deserialize, Serialize};

/// Query parameters for paginated OpenSharing v2 list endpoints.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PageParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_results: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub page_token: Option<String>,
}

/// Paginated response envelope carrying `items` and optional `nextPageToken`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListResponse<T> {
    #[serde(default = "Vec::new")]
    pub items: Vec<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
}

/// Slices `items` according to OpenSharing `maxResults` and `pageToken` parameters.
pub fn paginate<T: Clone>(
    items: &[T],
    max_results: Option<usize>,
    page_token: Option<&str>,
) -> Result<ListResponse<T>, String> {
    if max_results == Some(0) {
        return Err("maxResults must be greater than 0".to_string());
    }
    let offset = match page_token {
        None | Some("") => 0usize,
        Some(token) => token
            .parse::<usize>()
            .map_err(|_| format!("invalid pageToken '{token}'"))?,
    };
    if offset > items.len() {
        return Err(format!("pageToken offset {offset} is out of range"));
    }

    let limit = max_results.unwrap_or(items.len().saturating_sub(offset));
    let end = offset.saturating_add(limit).min(items.len());
    let page_items = items[offset..end].to_vec();
    let next_page_token = if end < items.len() {
        Some(end.to_string())
    } else {
        None
    };

    Ok(ListResponse {
        items: page_items,
        next_page_token,
    })
}
