use anyhow::{Context, Result};
use pioneer_crud_payloads::{
    BLOCK_BYTES, BlockPayload, Encoding, Family, Frame,
    dictionary::{Dictionaries, dictionary_id, frame_id},
    maintenance::{Pass, load},
    observation::hydrate,
};
use pioneer_entity::{execution_observation as fact, portable_payload_dictionary as entry};
use pioneer_postgres_test::with_database;
use sea_orm::{ConnectionTrait, DbBackend, EntityTrait, IntoActiveModel, Statement};
use sha2::{Digest, Sha256};

fn dictionary(family: Family, generation: i64) -> Result<entry::Model> {
    let samples: Vec<_> = (0..1024)
        .map(|i| format!(r#"{{"generation":{generation},"provider_source_item_id":"item-{i}","message":"sample {}","count":{}}}"#,i%19,i*41))
        .collect();
    let body = zstd::dict::from_samples(&samples, 4096)?;
    Ok(entry::Model {
        id: dictionary_id(&body)?,
        family: family.name().into(),
        generation,
        sha256: Sha256::digest(&body).to_vec(),
        body,
        through_key: None,
        after_key: None,
        complete: true,
        skipped: 0,
    })
}

#[tokio::test]
async fn generations_survive_restart_and_leave_other_frames_independent() -> Result<()> {
    let old = dictionary(Family::Value, 1)?;
    let new = dictionary(Family::Value, 2)?;
    let text = "example of a repeated UTF-8 message 🐾".repeat(40);
    let plain = Frame::encode(&text)?;
    let binding = Dictionaries::bind(std::slice::from_ref(&old), || {})?;
    let BlockPayload::Single(first) = BlockPayload::encode(&text)? else {
        panic!()
    };
    assert_eq!(frame_id(&first.bytes), Some(old.id));
    drop(binding);
    assert!(first.clone().decode(BLOCK_BYTES).is_err());

    let mut damaged = new.clone();
    damaged.sha256[0] ^= 1;
    assert!(Dictionaries::bind(&[damaged], || {}).is_err());
    let _binding = Dictionaries::bind(&[new.clone(), old], || {})?;
    let second = Frame::encode_for(Family::Value, &text)?;
    assert_eq!(frame_id(&second.bytes), Some(new.id));
    assert_eq!(first.decode(BLOCK_BYTES)?, text);
    assert_eq!(second.decode(BLOCK_BYTES)?, text);
    assert_eq!(plain.decode(BLOCK_BYTES)?, text);
    assert_eq!(
        Frame::encode_for(Family::Value, "")?.encoding,
        Encoding::Raw
    );
    assert_eq!(
        frame_id(&Frame::encode_for(Family::Task, &text)?.bytes),
        None
    );
    let BlockPayload::Split { blocks, .. } = BlockPayload::encode(&text.repeat(100))? else {
        panic!()
    };
    assert!(
        blocks
            .iter()
            .all(|block| frame_id(&block.frame.bytes).is_none())
    );
    Ok(())
}

#[tokio::test]
async fn conversion_checkpoints_only_committed_pages_and_restores_original_facts() -> Result<()> {
    with_database(async |fixture| {
        let db = fixture.connection();
        let facts = format!(r#"{{"provider_source_item_id":"source","message":"{}"}}"#, "exact string é ".repeat(90));
        db.execute_unprepared("INSERT INTO workspace (id,name) VALUES ('ws_dictionary','Dictionary fixture')").await?;
        db.execute_raw(Statement::from_sql_and_values(DbBackend::Postgres,
            "INSERT INTO execution_observation
                (sequence,workspace_id,operation_id,revision,source_revision,resolution_origin,
                 owner_kind,owner_id,kind,purpose,status,recorded_at_ms,facts_json)
             SELECT n, 'ws_dictionary', 'obs1_' || n::text, 0, 0, 'producer',
                    'workspace','ws_dictionary','provider_attempt','main','completed',1,$1
             FROM generate_series(1,129) n", [facts.clone().into()])).await?;
        let mut dict = dictionary(Family::Observation, 1)?;
        dict.complete = false;
        dict.through_key = Some("129".into());
        let id = dict.id;
        entry::Entity::insert(dict.into_active_model()).exec(db).await?;
        let binding = load(db, || {}).await?;

        // Reject publication after the cursor CAS. The entire page must roll back.
        db.execute_unprepared("ALTER TABLE execution_observation ADD CONSTRAINT reject_publication CHECK (facts_body IS NULL)").await?;
        let mut pass = Pass::default();
        for _ in Family::ALL { assert!(pass.step(db).await?); }
        assert!(pass.step(db).await.is_err());
        let state = entry::Entity::find_by_id(id).one(db).await?.context("missing state")?;
        assert_eq!(state.after_key, None);
        db.execute_unprepared("ALTER TABLE execution_observation DROP CONSTRAINT reject_publication").await?;
        let mut pass = Pass::default();
        for _ in 0..=Family::ALL.len() { assert!(pass.step(db).await?); }
        let state = entry::Entity::find_by_id(id).one(db).await?.context("missing checkpoint")?;
        assert_eq!(state.after_key.as_deref(), Some("128"));
        assert!(!state.complete);
        assert!(pass.converting());
        assert_eq!(fact::Entity::find_by_id(129).one(db).await?.unwrap().facts_json, facts);
        drop(binding);

        let _restarted = load(db, || {}).await?;
        let mut pass = Pass::default();
        for _ in 0..=Family::ALL.len() { assert!(pass.step(db).await?); }
        assert!(!pass.step(db).await?);
        assert!(!pass.converting());
        assert_eq!(pass.generation(), 1);
        let state = entry::Entity::find_by_id(id).one(db).await?.context("missing state")?;
        assert!(state.complete);
        assert_eq!(state.skipped, 0);
        for row in fact::Entity::find().all(db).await? {
            assert_eq!(frame_id(row.facts_body.as_deref().unwrap()), Some(id));
            assert_eq!(row.provider_source_item_id.as_deref(), Some("source"));
            assert_eq!(hydrate(row)?.facts_json, facts);
        }
        Ok(())
    }).await
}

#[tokio::test]
async fn conversion_preserves_raw_short_values_and_existing_owner_metadata() -> Result<()> {
    use pioneer_entity::{
        portable_payload_value as value, task_event as task, tool_output_chunk as tool,
    };
    with_database(async |fixture| {
        let db = fixture.connection();
        db.execute_unprepared(
            "INSERT INTO workspace (id,name) VALUES ('ws','Dictionary fixture');
             INSERT INTO thread (id,workspace_id,preview,mode,model,model_provider,status)
                VALUES ('thread','ws','','chat','model','provider','active');
             INSERT INTO turn (id,thread_id,status) VALUES ('turn','thread','running');"
        ).await?;
        let original = format!(r#"{{"text":"{}"}}"#, "sample 🙂 ".repeat(100));
        let hash = Sha256::digest(original.as_bytes()).to_vec();
        for sql in [
            "INSERT INTO portable_payload_value (id,body,codec,original_bytes,original_chars,sha256)
             VALUES ('a',$1,0,$2,$3,$4)",
            "INSERT INTO tool_output_chunk (ordinal,id,turn_id,item_id,text,text_encoding,text_original_bytes,text_original_chars,text_sha256)
             VALUES (1,'id','turn','item',$1,0,$2,$3,$4)",
            "INSERT INTO task_event (id,task_id,sequence,event_type,payload_json,payload_json_codec,payload_json_bytes,payload_json_chars,payload_json_sha256)
             VALUES ('event','task',1,'task/probe',$1,0,$2,$3,$4)",
        ] {
            db.execute_raw(Statement::from_sql_and_values(DbBackend::Postgres,sql,[
                original.as_bytes().to_vec().into(), (original.len() as i64).into(),
                (original.chars().count() as i64).into(), hash.clone().into()
            ])).await?;
        }
        db.execute_unprepared(
            "INSERT INTO portable_payload_value (id,body,codec,original_bytes,original_chars,sha256)
             VALUES ('b','x',0,1,1,sha256('x'::bytea)), ('c','bad',0,3,3,sha256('x'::bytea))"
        ).await?;
        for (family, generation, through) in [
            (Family::Value,1,"c"), (Family::Tool,2,"1"), (Family::Task,3,"event")
        ] {
            let mut row = dictionary(family, generation)?;
            row.complete = false;
            row.through_key = Some(through.into());
            entry::Entity::insert(row.into_active_model()).exec(db).await?;
        }
        let _binding = load(db, || {}).await?;
        let mut pass = Pass::default();
        for _ in 0..7 { assert!(pass.step(db).await?); }
        assert!(!pass.step(db).await?);
        let value = value::Entity::find_by_id("a").one(db).await?.unwrap();
        let task = task::Entity::find_by_id("event").one(db).await?.unwrap();
        let tool = tool::Entity::find_by_id("id").one(db).await?.unwrap();
        assert_eq!(tool.ordinal, 1);
        for (bytes, codec, sha256) in [
            (value.body.unwrap(),value.codec.unwrap(),value.sha256),
            (tool.text,tool.text_encoding,tool.text_sha256),
            (task.payload_json,task.payload_json_codec,task.payload_json_sha256),
        ] {
            assert!(frame_id(&bytes).is_some());
            assert_eq!(hash,sha256);
            let frame = Frame { encoding: codec.try_into()?, bytes, original_bytes: original.len(),
                original_chars: original.chars().count(), sha256: sha256.as_slice().try_into()? };
            assert_eq!(frame.decode(BLOCK_BYTES)?,original);
        }
        assert_eq!(value::Entity::find_by_id("b").one(db).await?.unwrap().codec,Some(0));
        assert_eq!(value::Entity::find_by_id("c").one(db).await?.unwrap().body.unwrap(), b"bad");
        let states = entry::Entity::find().all(db).await?;
        assert!(states.iter().all(|row| row.complete));
        assert_eq!(states.iter().map(|row| row.skipped).sum::<i64>(),1);
        Ok(())
    }).await
}

#[tokio::test]
async fn a_local_corpus_activates_one_durable_dictionary_for_new_writes() -> Result<()> {
    with_database(async |fixture| {
        let db = fixture.connection();
        db.execute_unprepared(
            "INSERT INTO workspace (id,name) VALUES ('training','Training fixture');
             INSERT INTO execution_observation
                (workspace_id,operation_id,revision,source_revision,resolution_origin,
                 owner_kind,owner_id,kind,purpose,status,recorded_at_ms,facts_json)
             SELECT 'training','op-' || n::text,0,0,'producer','workspace','training',
                    'provider_attempt','main','completed',n,
                    json_build_object('sample',n,'entries',json_agg(json_build_object(
                        'trace', (n * 97 + i)::text, 'description', 'repeated text for training',
                        'duration', (n*31+i) % 113) ORDER BY i))::text
             FROM generate_series(1,1400) n CROSS JOIN generate_series(1,64) i GROUP BY n",
        )
        .await?;
        let binding = load(db, || {}).await?;
        let mut pass = Pass::default();
        for _ in 0..64 {
            if !pass.step(db).await? {
                break;
            }
        }
        assert!(!pass.step(db).await?);
        let rows = entry::Entity::find().all(db).await?;
        assert_eq!(rows.len(), 1);
        let dict = &rows[0];
        assert_eq!(dict.family, Family::Observation.name());
        assert!(dict.complete && dict.body.len() <= 256 * 1024);
        let text = r#"{"description":"repeated text for training","duration":42}"#.repeat(20);
        let written = Frame::encode_for(Family::Observation, &text)?;
        assert_eq!(frame_id(&written.bytes), Some(dict.id));
        drop(binding);
        let _reloaded = load(db, || {}).await?;
        assert_eq!(written.decode(BLOCK_BYTES)?, text);
        Ok(())
    })
    .await
}
