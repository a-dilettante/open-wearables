"""Transactional workout discovery across every ingestion transport.

The per-owner clock is locked until commit. A sequence alone is unsafe: a
consumer could acknowledge a later committed sequence before an earlier
transaction commits, permanently skipping its event.

Revision ID: workout_change_feed
Revises: garmin_recorder_generation
"""

from alembic import op

revision = "workout_change_feed"
down_revision = "garmin_recorder_generation"
branch_labels = None
depends_on = None

DDL = r"""
CREATE TABLE workout_change_clock (
 user_id uuid PRIMARY KEY REFERENCES "user"(id) ON DELETE CASCADE,
 revision bigint NOT NULL DEFAULT 0, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE workout_change (
 user_id uuid NOT NULL REFERENCES "user"(id) ON DELETE CASCADE,
 revision bigint NOT NULL, event_record_id uuid NOT NULL, event_type text NOT NULL,
 payload jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
 delivered_at timestamptz, attempts integer NOT NULL DEFAULT 0,
 next_attempt_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(user_id, revision)
);
CREATE INDEX ix_workout_change_delivery ON workout_change(delivered_at,next_attempt_at);
CREATE INDEX ix_workout_change_record ON workout_change(event_record_id);
CREATE FUNCTION ow_append_workout_change(rec jsonb, operation text, prior_deleted_at timestamptz DEFAULT NULL)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE src data_source%ROWTYPE; owner uuid; rev bigint; data jsonb; event_name text;
 stamp timestamptz := clock_timestamp(); previous_payload jsonb;
BEGIN
 IF rec->>'category' <> 'workout' THEN RETURN; END IF;
 SELECT * INTO src FROM data_source WHERE id=(rec->>'data_source_id')::uuid;
 owner := src.user_id;
 IF owner IS NULL THEN
   SELECT payload INTO previous_payload FROM workout_change
    WHERE event_record_id=(rec->>'id')::uuid ORDER BY revision DESC LIMIT 1;
   owner := (previous_payload->'data'->>'user_id')::uuid;
 END IF;
 -- Account deletion removes its change history, never recreates an owner.
 IF owner IS NULL OR NOT EXISTS(SELECT 1 FROM "user" WHERE id=owner) THEN RETURN; END IF;
 IF prior_deleted_at IS NOT NULL THEN stamp := greatest(stamp, prior_deleted_at + interval '1 microsecond'); END IF;
 event_name := CASE operation WHEN 'created' THEN 'workout.created'
                  WHEN 'deleted' THEN 'workout.deleted' ELSE 'workout.updated' END;
 data := jsonb_build_object(
  'id',rec->>'id','user_id',owner,'external_id',CASE WHEN src.provider='strava' THEN NULL ELSE rec->>'external_id' END,
  'data_source_id',rec->>'data_source_id','start_time',rec->>'start_datetime',
  'end_time',rec->>'end_datetime','zone_offset',CASE WHEN src.provider='strava' THEN NULL ELSE rec->>'zone_offset' END,
  'type',CASE WHEN src.provider='strava' THEN 'unknown' ELSE rec->>'type' END,
  'duration_seconds',CASE WHEN src.provider='strava' THEN NULL ELSE rec->'duration_seconds' END,
  'source',COALESCE(CASE WHEN src.id IS NOT NULL THEN jsonb_build_object(
    'provider',src.provider,'source',src.source,'device',src.device_model,
    'device_type',src.device_type,'device_id',src.device_id,'source_app_id',src.source_app_id,
    'device_manufacturer',src.device_manufacturer,'integration',src.provider) END,
    previous_payload->'data'->'source')
 );
 IF operation='deleted' THEN
  DELETE FROM workout_change WHERE event_record_id=(rec->>'id')::uuid AND user_id=owner;
  data := jsonb_build_object('id',rec->>'id','user_id',owner,'data_source_id',rec->>'data_source_id',
    'source',jsonb_build_object('provider',data->'source'->>'provider'));
  data := data || jsonb_build_object('deleted_at',COALESCE((rec->>'deleted_at')::timestamptz,stamp));
 END IF;
 IF operation='restored' THEN
  data := data || jsonb_build_object('restored_at',stamp,'prior_deleted_at',prior_deleted_at);
 END IF;
 INSERT INTO workout_change_clock(user_id,revision) VALUES(owner,1)
 ON CONFLICT(user_id) DO UPDATE SET revision=workout_change_clock.revision+1 RETURNING revision INTO rev;
 INSERT INTO workout_change(user_id,revision,event_record_id,event_type,payload,created_at)
 VALUES(owner,rev,(rec->>'id')::uuid,event_name,jsonb_build_object('type',event_name,'data',data),stamp);
END $$;
CREATE FUNCTION ow_capture_workout_change() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE rec event_record%ROWTYPE; operation text := 'updated';
BEGIN
 IF TG_TABLE_NAME='event_record' THEN
  IF TG_OP='DELETE' THEN PERFORM ow_append_workout_change(to_jsonb(OLD),'deleted'); RETURN OLD; END IF;
  IF TG_OP='UPDATE' AND NEW IS NOT DISTINCT FROM OLD THEN RETURN NEW; END IF;
  IF TG_OP='INSERT' THEN operation := 'created';
  ELSIF NEW.deleted_at IS NOT NULL THEN operation := 'deleted';
  ELSIF OLD.deleted_at IS NOT NULL THEN
   PERFORM ow_append_workout_change(to_jsonb(NEW),'restored',OLD.deleted_at); RETURN NEW;
  END IF;
  PERFORM ow_append_workout_change(to_jsonb(NEW),operation); RETURN NEW;
 END IF;
 IF TG_OP='UPDATE' AND NEW IS NOT DISTINCT FROM OLD THEN RETURN NEW; END IF;
 IF TG_TABLE_NAME='workout_source_identity' THEN
  SELECT * INTO rec FROM event_record WHERE id=NEW.event_record_id;
 ELSE
  SELECT * INTO rec FROM event_record WHERE id=NEW.record_id;
 END IF;
 IF rec.id IS NOT NULL AND rec.deleted_at IS NULL THEN
  PERFORM ow_append_workout_change(to_jsonb(rec),'updated');
 END IF;
 RETURN NEW;
END $$;
CREATE FUNCTION ow_capture_workout_source_removal() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE rec event_record%ROWTYPE;
BEGIN
 -- Capture before the source disappears, including workouts predating the
 -- feed. The event cascade may follow; the final tombstone remains ordered.
 FOR rec IN SELECT * FROM event_record WHERE data_source_id=OLD.id AND category='workout'
 LOOP PERFORM ow_append_workout_change(to_jsonb(rec),'deleted'); END LOOP;
 RETURN OLD;
END $$;
CREATE TRIGGER workout_change_source_delete BEFORE DELETE ON data_source
 FOR EACH ROW EXECUTE FUNCTION ow_capture_workout_source_removal();
CREATE TRIGGER workout_change_event AFTER INSERT OR UPDATE OR DELETE ON event_record
 FOR EACH ROW EXECUTE FUNCTION ow_capture_workout_change();
CREATE TRIGGER workout_change_detail AFTER INSERT OR UPDATE ON workout_details
 FOR EACH ROW EXECUTE FUNCTION ow_capture_workout_change();
CREATE TRIGGER workout_change_identity AFTER INSERT OR UPDATE ON workout_source_identity
 FOR EACH ROW EXECUTE FUNCTION ow_capture_workout_change();
"""


def upgrade() -> None:
    op.execute(DDL)


def downgrade() -> None:
    op.execute("DROP TRIGGER IF EXISTS workout_change_source_delete ON data_source")
    op.execute("DROP FUNCTION IF EXISTS ow_capture_workout_source_removal()")
    op.execute("DROP TRIGGER IF EXISTS workout_change_identity ON workout_source_identity")
    op.execute("DROP TRIGGER IF EXISTS workout_change_detail ON workout_details")
    op.execute("DROP TRIGGER IF EXISTS workout_change_event ON event_record")
    op.execute("DROP FUNCTION IF EXISTS ow_capture_workout_change()")
    op.execute("DROP FUNCTION IF EXISTS ow_append_workout_change(jsonb,text,timestamptz)")
    op.drop_table("workout_change")
    op.drop_table("workout_change_clock")
