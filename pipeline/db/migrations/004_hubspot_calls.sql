-- HubSpot call engagements.
--
-- Phase 0 finding: the Aircall<->HubSpot integration embeds the Aircall call id
-- in `hs_call_body`, and associates each engagement with the deal and contacts.
-- That gives an exact Aircall-call -> CRM-record mapping, which is a much
-- stronger transaction join than matching on phone number and a time window.

CREATE TABLE IF NOT EXISTS hubspot_calls (
    hs_call_id      text PRIMARY KEY,
    aircall_call_id bigint,
    deal_ids        text[],
    contact_ids     text[],
    disposition     text,
    recording_url   text,      -- empty in this portal; audio comes from Aircall
    has_transcript  boolean,
    occurred_at     timestamptz,
    properties      jsonb,
    synced_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS hubspot_calls_aircall_idx ON hubspot_calls (aircall_call_id);
CREATE INDEX IF NOT EXISTS hubspot_calls_deals_idx   ON hubspot_calls USING gin (deal_ids);
