-- sends federated: UNION ALL
-- plan-lacks federated: UnionExec
SELECT a FROM u UNION ALL (SELECT a FROM v ORDER BY a DESC LIMIT 1);

-- sends federated: UNION ALL
-- plan-lacks federated: UnionExec
(SELECT a FROM u ORDER BY a LIMIT 2) UNION ALL (SELECT a FROM v ORDER BY a DESC LIMIT 1);

-- sends federated: UNION ALL
-- plan-lacks federated: UnionExec
SELECT a FROM u UNION ALL (SELECT a FROM v ORDER BY a LIMIT 1 OFFSET 1);
