package io.github.aspen_ddp.amoebagraph.impl.commit

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{GraphDatabase, GraphId}
import io.github.aspen_ddp.amoebagraph.error.IdAlreadyInUse
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, ObjectReads}
import io.github.aspen_ddp.amoebagraph.impl.records.{IndexEntry, RecordCodec}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAtRevision, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyAlreadyExists, KeyValueObjectPointer, ObjectRevision, Value}

import scala.concurrent.{ExecutionContext, Future}

/** Stages a commit's changes to the vertex and edge indexes and to the label trees */
private[commit] class IndexStaging(db: GraphDatabase):

  import CommitAttempt.sequentially
  import IndexStaging.IndexWrite

  private given ExecutionContext = db.client.clientContext

  /** Writes ids' entries in the vertex or edge index: a new id's under `DoesNotExist`, an id whose key the attempt
    * read (live or tombstone) at the key's revision as read. An id taken since it was read fails `IdAlreadyInUse`; a
    * key otherwise changed since is a collision
    */
  def stageIdIndex(kind: IndexKind, writes: Vector[IndexWrite])(using Transaction): Future[Unit] =
    if writes.isEmpty then
      Future.unit
    else
      val inserts = writes.toList.map: w =>
        TKVLInsert(ObjectReads.idKey(w.id), Value(RecordCodec.encode(w.entry)),
          requireDoesNotExist = w.revision.isEmpty, requiredRevision = w.revision)
      db.indexes.tree(kind).flatMap(_.prepareUpdates(inserts, Nil)).recoverWith:
        case e: KeyAlreadyExists => Future.failed(IdAlreadyInUse(GraphId(ByteString.copyFrom(e.key.bytes))))
        case _: KeyNotAtRevision => Future.failed(Collided("an index entry changed after it was read"))

  /** Inserts each new id into its label's tree, creating the tree of a label used for the first time, and deletes
    * each removed id from its label's tree. An id removed and created again under one label is one insert, which
    * replaces its entry. A label another transaction used first since it was read is a collision: the next attempt
    * finds its tree
    *
    * @param kind the vertex or edge label index
    * @param inserts the label, id and pointer of each new vertex or edge
    * @param deletes the label and id of each removed vertex or edge
    */
  def stageLabels(kind: IndexKind, hosts: Map[String, Option[KeyValueObjectPointer]],
                  inserts: Vector[(String, GraphId, DataObjectPointer)], deletes: Vector[(String, GraphId)])
                 (using Transaction): Future[Unit] =
    val labels = (inserts.map(_._1) ++ deletes.map(_._1)).distinct
    val insertsByLabel = inserts.groupMap(_._1)(e => ObjectReads.idKey(e._2) -> Value(e._3.toArray))
    val deletesByLabel = deletes.groupMap(_._1)(e => ObjectReads.idKey(e._2))

    sequentially(labels): label =>
      val puts = insertsByLabel.getOrElse(label, Vector())
      val removes = deletesByLabel.getOrElse(label, Vector()).filterNot(k => puts.exists(_._1 == k))
      hosts(label) match
        case Some(host) =>
          db.indexes.labelTree(host)
            .flatMap(_.prepareUpdates(puts.toList.map((k, v) => TKVLInsert(k, v)), removes.toList)).map(_ => None)
        case None if removes.nonEmpty =>
          Future.failed(Collided("the label tree of a removed vertex or edge was not found"))
        case None =>
          db.indexes.newLabelHost(puts.toMap).map: host =>
            Some(TKVLInsert(ObjectReads.labelKey(label), Value(host.toArray), requireDoesNotExist = true))
    .flatMap: newLabels =>
      if newLabels.flatten.isEmpty then
        Future.unit
      else
        db.indexes.tree(kind).flatMap(_.prepareUpdates(newLabels.flatten.toList, Nil)).recoverWith:
          case _: KeyAlreadyExists => Future.failed(Collided("a label's first use lost to another transaction's"))

private[commit] object IndexStaging:

  /** An entry written for `id` in the vertex or edge index.
    *
    * @param revision the revision of the id's key as read, None if the index did not hold it
    */
  final case class IndexWrite(id: GraphId, entry: IndexEntry, revision: Option[ObjectRevision])
