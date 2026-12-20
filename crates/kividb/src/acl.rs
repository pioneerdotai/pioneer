use crate::server::Server;
use anyhow::Result;
use sha2::{Digest, Sha256};

impl Server {
    pub async fn revoke(&self, id: &str) -> Result<()> {
        self.admin().await?.command(&["ACL", "DELUSER", id]).await?;
        Ok(())
    }
    pub async fn set_user(&self, id: &str, pass: Option<&str>, lua: bool) -> Result<()> {
        let mut admin = self.admin().await?;
        // DELUSER also disconnects clients authenticated with a previous lease.
        admin.command(&["ACL", "DELUSER", id]).await?;
        let key = format!("~app:{id}:*");
        let channel = format!("&app:{id}:*");
        let password =
            pass.map(|pass| format!("#{}", hex::encode(Sha256::digest(pass.as_bytes()))));
        let mut rules = vec![
            "ACL",
            "SETUSER",
            id,
            "reset",
            if password.is_some() { "on" } else { "off" },
            &key,
            &channel,
            "+@read",
            "+@write",
            "+@transaction",
            "+@pubsub",
            "+@blocking",
            "-@dangerous",
            "-@admin",
            "-@scripting",
            "-keys",
            "-scan",
            "-randomkey",
            "-pubsub",
            "-dbsize",
            "-select",
            "-move",
            "-copy",
            "-sort",
            "-sort_ro",
            "+ping",
            "+echo",
            "+hello",
            "+info",
            "+client|setname",
            "+client|setinfo",
        ];
        if let Some(hash) = &password {
            rules.push(hash.as_str());
        }
        if lua {
            rules.extend(["+eval", "+evalsha", "+script|load", "+script|exists"]);
        }
        admin.command(&rules).await?;
        Ok(())
    }
}
