//! Pre-workspace project creation: namespace discovery and one `POST /projects`.
//! This is the only write the checkout connection admits; it carries
//! [`RequestProvenance::ProjectCreate`] so no other write can reuse it.
use serde::{Deserialize, Serialize};

use super::{
    avatars, encode, number, string, to_repo, Error, GitLabSourceControl, Method, Page, PageParams,
    Purpose, Repo, RequestProvenance, RequestScope, Result, Value,
};

/// Kind of a GitLab namespace a project can be created in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GitlabNamespaceKind {
    User,
    Group,
}

/// A namespace returned by `GET /namespaces`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GitlabNamespace {
    pub full_path: String,
    pub name: String,
    pub kind: GitlabNamespaceKind,
    /// Validated HTTPS image under the owner-avatar rules, if any.
    pub avatar_url: Option<String>,
}

/// Visibility of a new project.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GitlabProjectVisibility {
    #[default]
    Private,
    Public,
}

impl GitlabProjectVisibility {
    fn as_str(self) -> &'static str {
        match self {
            Self::Private => "private",
            Self::Public => "public",
        }
    }
}

/// Message of the [`Error::Conflict`] a taken project path produces.
pub const PROJECT_PATH_TAKEN: &str = "GitLab project path has already been taken";

impl Error {
    /// A `POST /projects` GitLab refused because the path or name is taken in
    /// the namespace.
    #[must_use]
    pub fn is_project_path_taken(&self) -> bool {
        matches!(self, Self::Conflict(message) if message == PROJECT_PATH_TAKEN)
    }
}

fn to_namespace(instance: &crate::GitlabInstance, value: &Value) -> Option<GitlabNamespace> {
    let kind = match value["kind"].as_str()? {
        "user" => GitlabNamespaceKind::User,
        "group" => GitlabNamespaceKind::Group,
        _ => return None,
    };
    let full_path = value["full_path"].as_str().filter(|p| !p.is_empty())?;
    Some(GitlabNamespace {
        full_path: full_path.into(),
        name: value["name"].as_str().unwrap_or(full_path).into(),
        kind,
        avatar_url: value["avatar_url"]
            .as_str()
            .and_then(|raw| avatars::validated(instance, raw)),
    })
}

impl GitLabSourceControl {
    /// One page of candidate namespaces, at most `page.limit` items: the
    /// user's personal namespace (`GET /user`) leads the first page only (no
    /// cursor) and, with a `query`, only when its path or name contains it
    /// (ASCII case-insensitive); then the groups `GET /namespaces` returns,
    /// in forge order. Groups are read `limit - 1` per page so the first page
    /// fits its personal row; with `limit` 1 the first page is the personal
    /// namespace alone and its cursor starts the groups.
    ///
    /// # Errors
    /// Preserves typed upstream and pagination failures.
    pub async fn list_namespaces(
        &self,
        query: Option<&str>,
        page: PageParams,
    ) -> Result<Page<GitlabNamespace>> {
        let query = query.map(str::trim).filter(|q| !q.is_empty());
        let limit = page.limit.clamp(1, 100);
        let group_limit = limit.saturating_sub(1).max(1);
        let params: Vec<(String, String)> = query
            .map(|q| vec![("search".into(), q.into())])
            .unwrap_or_default();
        let instance = self.descriptor.instance();
        let mut items = Vec::new();
        if page.cursor.is_none() {
            let user = self.get("user").await?;
            let username = string(&user, "username")?;
            let name = user["name"].as_str().unwrap_or(&username).to_owned();
            let matches = query.is_none_or(|q| {
                let q = q.to_ascii_lowercase();
                username.to_ascii_lowercase().contains(&q) || name.to_ascii_lowercase().contains(&q)
            });
            if matches {
                items.push(GitlabNamespace {
                    avatar_url: user["avatar_url"]
                        .as_str()
                        .and_then(|raw| avatars::validated(instance, raw)),
                    full_path: username,
                    name,
                    kind: GitlabNamespaceKind::User,
                });
                if limit == 1 {
                    return Ok(Page {
                        items,
                        next_cursor: Some(self.page_cursor("namespaces", &params, 1, 1)?),
                    });
                }
            }
        }
        let groups = self
            .page(
                "namespaces",
                params,
                PageParams {
                    limit: group_limit,
                    cursor: page.cursor,
                },
            )
            .await?;
        items.extend(
            groups
                .items
                .iter()
                .filter_map(|v| to_namespace(instance, v))
                .filter(|n| n.kind == GitlabNamespaceKind::Group),
        );
        Ok(Page {
            items,
            next_cursor: groups.next_cursor,
        })
    }

    /// Create `namespace_path/name` with one README commit. Resolves the
    /// namespace id first; a taken path is a conflict for which
    /// [`Error::is_project_path_taken`] holds.
    ///
    /// # Errors
    /// Typed upstream failures; a namespace response for another path is
    /// [`Error::NotFound`]; an ambiguous write is `WriteUncertain`.
    pub async fn create_project(
        &self,
        namespace_path: &str,
        name: &str,
        visibility: GitlabProjectVisibility,
    ) -> Result<Repo> {
        let namespace = self
            .get(&format!("namespaces/{}", encode(namespace_path)))
            .await?;
        let namespace_id = number(&namespace, "id")?;
        if string(&namespace, "full_path")? != namespace_path {
            return Err(Error::NotFound(format!(
                "GitLab namespace {namespace_path}"
            )));
        }
        let (value, _) = self
            .request_scoped(
                Method::POST,
                "projects",
                &[],
                Some(serde_json::json!({
                    "namespace_id": namespace_id,
                    "path": name,
                    "name": name,
                    "visibility": visibility.as_str(),
                    "initialize_with_readme": true,
                })),
                RequestScope {
                    purpose: Purpose::ProjectCreate,
                    provenance: RequestProvenance::ProjectCreate,
                },
            )
            .await?;
        to_repo(self.descriptor.instance(), value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn namespaces_keep_user_and_group_kinds_only() {
        let instance = crate::GitlabInstance::parse("https://gitlab.example").unwrap();
        let user = to_namespace(
            &instance,
            &json!({"kind":"user","full_path":"alice","name":"Alice","avatar_url":"https://gitlab.example/a.png"}),
        )
        .unwrap();
        assert_eq!(user.kind, GitlabNamespaceKind::User);
        assert_eq!(
            user.avatar_url.as_deref(),
            Some("https://gitlab.example/a.png")
        );
        let group = to_namespace(
            &instance,
            &json!({"kind":"group","full_path":"team/sub","name":"sub","avatar_url":"http://insecure/a.png"}),
        )
        .unwrap();
        assert_eq!(group.full_path, "team/sub");
        assert_eq!(group.avatar_url, None, "non-HTTPS avatars are dropped");
        assert!(to_namespace(&instance, &json!({"kind":"other","full_path":"x"})).is_none());
        assert!(to_namespace(&instance, &json!({"kind":"group","full_path":""})).is_none());
    }

    #[test]
    fn only_the_exact_taken_conflict_is_name_taken() {
        assert!(Error::Conflict(PROJECT_PATH_TAKEN.into()).is_project_path_taken());
        assert!(!Error::Conflict("GitLab HTTP 400".into()).is_project_path_taken());
    }
}
