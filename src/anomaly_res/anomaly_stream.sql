-- Execute These in Stream Processing Server 172.22.24.21

CREATE SOURCE fg_up_anomaly_stream (
    date DATE,
    time TIME,
    duration DECIMAL,
    proto VARCHAR,
    dstip VARCHAR,
    srcip VARCHAR,
    rcvdbyte VARCHAR,
    action VARCHAR,
    dstintf VARCHAR,
    srcport VARCHAR,
    eventtime VARCHAR,
    dstport DECIMAL,
    sentbyte DECIMAL,
    srcintf VARCHAR,
    poluuid VARCHAR,
    sessionid VARCHAR,
    service VARCHAR,
    sentpkt DECIMAL,
    rcvdpkt DECIMAL,
    ul_mbps DECIMAL,
    dl_mbps DECIMAL,
    iso_pred VARCHAR,
    lof_pred VARCHAR,
    final_consensus BOOLEAN

) WITH (
    connector = 'kafka',
    topic = 'fg_up_anomaly',
    properties.bootstrap.server = 'redpanda-0:9092',
    scan.startup.mode = 'latest'
) FORMAT PLAIN ENCODE JSON;



CREATE MATERIALIZED VIEW fg_up_anomaly fg_up_anomaly AS 
SELECT
("date" + "time") AS eventtime_iso,
duration,
proto ,
dstip ,
srcip ,
rcvdbyte,
action ,
dstintf ,
srcport ,
eventtime,
dstport ,
sentbyte,
srcintf,
poluuid,
sessionid,
service,
sentpkt,
rcvdpkt,
ul_mbps,
dl_mbps,
iso_pred,
lof_pred ,
final_consensus 

FROM fg_up_anomaly_stream
WHERE ("date" + "time") > NOW() - INTERVAL '360' MINUTE;



CREATE SINK fg_up_anomaly_sink_dw_vector FROM fg_up_anomaly
WITH (
    connector = 'doris',
    type = 'append-only',
    doris.url = 'http://fe-01:8030',
    doris.user = 'root',
    doris.password = '',
    doris.database = 'epc',
    doris.table = 'fg_up_anomaly_vector',
    force_append_only = 'true'
);

CREATE SINK fg_up_anomaly_sink_dw_per_combo FROM fg_up_anomaly
WITH (
    connector = 'doris',
    type = 'append-only',
    doris.url = 'http://fe-01:8030',
    doris.user = 'root',
    doris.password = '',
    doris.database = 'epc',
    doris.table = 'fg_up_anomaly_per_combo',
    force_append_only = 'true'
);