# Changelog

<!--

## Unreleased
-->

## 1.0.402 (2026-12-17)

- Fix for pulls skipping rows that share the last pulled row's modified timestamp, by resuming within that timestamp group by primary key before pulling newer rows

## 1.0.401 (2026-10-23)

- Fix for idle mouse move events causing issues in phoenix when interacting with the map

## 1.0.4 (2023-08-16)

- Fix to enable multiple replications to run simultaneously, now for real (#9, #10)

## 1.0.1 (2023-06-24)

- Fix to enable multiple replications to run simultaneously (#9)
- Using new ReplicationOptions types from rxdb directly (#2)
