CREATE TABLE IF NOT EXIST epc.fg_up_anomaly_per_combo(

    `sessionid` VARCHAR(150),
    `eventtime_iso` DATETIME,
    `duration` DECIMAL,
    `proto` VARCHAR(150),
    `dstip` VARCHAR(150),
    `srcip` VARCHAR(150),
    `rcvdbyte` VARCHAR(150),
    `action` VARCHAR(150),
    `dstintf` VARCHAR(150),
    `srcport` VARCHAR(150),
    `eventtime` VARCHAR(150),
    `dstport` DECIMAL,
    `sentbyte` DECIMAL,
    `srcintf` VARCHAR(150),
    `poluuid` VARCHAR(150),
    `service` VARCHAR(150),
    `sentpkt` DECIMAL,
    `rcvdpkt` DECIMAL,
    `ul_mbps` DECIMAL,
    `dl_mbps` DECIMAL,
    `iso_pred` VARCHAR(150),
    `lof_pred` VARCHAR(150),
    `final_consensus` BOOLEAN
    )
UNIQUE KEY(
    `sessionid`
)
    DISTRIBUTED BY HASH(sessionid) BUCKETS 10
        PROPERTIES(
            'replication_num' = '1'
        )





CREATE TABLE IF NOT EXIST epc.fg_up_anomaly_per_combo(

    `sessionid` VARCHAR(150),
    `eventtime_iso` DATETIME,
    `duration` DECIMAL,
    `proto` VARCHAR(150),
    `dstip` VARCHAR(150),
    `srcip` VARCHAR(150),
    `rcvdbyte` VARCHAR(150),
    `action` VARCHAR(150),
    `dstintf` VARCHAR(150),
    `srcport` VARCHAR(150),
    `eventtime` VARCHAR(150),
    `dstport` DECIMAL,
    `sentbyte` DECIMAL,
    `srcintf` VARCHAR(150),
    `poluuid` VARCHAR(150),
    `service` VARCHAR(150),
    `sentpkt` DECIMAL,
    `rcvdpkt` DECIMAL,
    `ul_mbps` DECIMAL,
    `dl_mbps` DECIMAL,
    `iso_pred` VARCHAR(150),
    `lof_pred` VARCHAR(150),
    `final_consensus` BOOLEAN
    )
UNIQUE KEY(
    `sessionid`
)
    DISTRIBUTED BY HASH(sessionid) BUCKETS 10
        PROPERTIES(
            'replication_num' = '1'
        )