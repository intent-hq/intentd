-- `senderVerified` marks a lineage message the daemon composed itself
-- (PROTOCOL §5.17 "Lineage sender capability"). Before the daemon reserved
-- it, agent sends kept any caller-supplied metadata key, so a stored message
-- or queued send may carry a forged marker. Remove every existing copy once;
-- from here on only daemon-composed sends write it.
UPDATE agent_message SET metadata = json_remove(metadata, '$.senderVerified')
WHERE metadata LIKE '%senderVerified%' AND CASE WHEN json_valid(metadata)
  THEN json_type(metadata, '$.senderVerified') IS NOT NULL ELSE 0 END;

UPDATE agent_queue SET payload = json_remove(payload, '$.messageMetadata.senderVerified')
WHERE payload LIKE '%senderVerified%' AND CASE WHEN json_valid(payload)
  THEN json_type(payload, '$.messageMetadata.senderVerified') IS NOT NULL ELSE 0 END;
