# AmoebaGraph

AmoebaGraph is a graph database library written in Scala 3, built on [Aspen](https://github.com/aspen-ddp/aspen), a
distributed data platform. Vertices and edges carry properties and are stored in Aspen objects, and every change commits
as an Aspen transaction.

## Building

Aspen is not published to a public repository yet. Run `sbt publishLocal` in an Aspen checkout first (and again after
any Aspen change), then:

    sbt test

The design is in `docs/superpowers/specs/2026-12-09-amoebagraph-foundation-design.md`; open work is in `Backlog.txt`.

## Command line

The `amoebagraph` program creates and lists databases. Both commands take the path of an Aspen client config file first
(as `amoebafs` does).

    amoebagraph create <client-config> [options] <name> <allocator>
    amoebagraph list <client-config>

`<allocator>` is the name or UUID of a storage pool or allocation group. It holds the database's index trees and its
vertex, edge and property tree nodes, unless `--index <allocator>` or `--node <allocator>` names another for either.
A name already in use, an unknown allocator, and a configuration the allocators cannot hold each fail with a one-line
error.

The limits keep the library's defaults unless given, in bytes: `--vertex-embedded`, `--edge-embedded`,
`--property-tree-node`, `--index-node`, `--key-limit`, `--embedded-value` and `--absolute-value`. For example:

    amoebagraph create client.yaml --node bulk --key-limit 4096 social fast
