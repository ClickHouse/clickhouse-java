package com.clickhouse.client.insert;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class PojoWithTime64 {

    int rowId;

    Instant time;

    int tail;
}
