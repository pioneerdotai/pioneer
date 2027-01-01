//! Explicit Apps operations. Physical VM names and credentials are never caller inputs.
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
macro_rules! args {
 ($name:ident { $($f:ident:$ty:ty),* $(,)? })=>{
 #[derive(Debug,Deserialize,Serialize,JsonSchema)]
 #[serde(deny_unknown_fields)]
 pub struct $name { $(pub $f:$ty,)* }
 }
}
args!(Create {project_id:String,copy_id:String,generation:i64,request_id:String,cpus:Option<u8>,memory_mib:Option<u32>,root_mib:Option<u32>,project_mib:Option<u32>,network:Option<bool>,allow_admin:Option<bool>,dev_ports:Option<Vec<u16>>,import_files:Option<Vec<String>>});
args!(List {after:Option<String>});
args!(Get { env_id: String });
args!(Start {
    env_id: String,
    expected_version: i64,
    dev_ports: Option<Vec<u16>>,
    request_id: String
});
pub type Stop = Start;
pub type Restart = Start;
pub type Remove = Start;
args!(Exec {env_id:String,boot_id:String,request_id:String,program:String,args:Option<Vec<String>>,cwd:Option<String>,env:Option<Vec<crate::app_development::Variable>>,admin:Option<bool>,stdin:Option<bool>,background:Option<bool>,timeout_ms:Option<u64>,wait_ms:Option<u64>});
args!(Processes {
    env_id: String,
    boot_id: String
});
args!(ProcessGet {
    env_id: String,
    boot_id: String,
    process_id: String
});
args!(ProcessOutput {env_id:String,boot_id:String,process_id:String,cursor:Option<u64>,limit_bytes:Option<usize>});
args!(ProcessInput {env_id:String,boot_id:String,process_id:String,request_id:String,offset:u64,text:Option<String>,base64:Option<String>,eof:Option<bool>});
args!(ProcessStop {
    env_id: String,
    boot_id: String,
    process_id: String,
    request_id: String
});
