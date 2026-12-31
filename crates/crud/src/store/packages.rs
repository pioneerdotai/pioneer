pub(crate) mod plugins;
mod skills_and_mcp;

impl crate::CrudStore {
    pub fn app_projects(
        &self,
        workspace: &str,
        owner: &str,
    ) -> pioneer_crud_packages::app_projects::AppProjects {
        pioneer_crud_packages::app_projects::AppProjects::new(
            self.connection.clone(),
            workspace,
            owner,
        )
    }
}
