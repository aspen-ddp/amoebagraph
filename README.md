# AmoebaGraph

AmoebaGraph is a graph database library written in Scala 3, built on [Aspen](https://github.com/aspen-ddp/aspen), a
distributed data platform. Vertices and edges carry properties and are stored in Aspen objects, and every change commits
as an Aspen transaction.

## Building

Aspen is not published to a public repository yet. Run `sbt publishLocal` in an Aspen checkout first (and again after
any Aspen change), then:

    sbt test

The design is in `docs/superpowers/specs/2026-12-09-amoebagraph-foundation-design.md`; open work is in `Backlog.txt`.
