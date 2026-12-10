package io.github.aspen_ddp.amoebagraph.impl.commit

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{GraphDatabase, GraphId}
import io.github.aspen_ddp.amoebagraph.error.IdAlreadyInUse
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, Limits, ObjectReads}
import io.github.aspen_ddp.amoebagraph.impl.records.{IndexEntry, LabelEntry, RecordCodec}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAtRevision, TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyAlreadyExists, KeyValueObjectPointer, ObjectRevision, Value}

import scala.concurrent.{ExecutionContext, Future}

/** Stages a commit's changes to the vertex and edge indexes and to the label trees, each tree's in one batch, which
  * also checks the keys the transaction's reads saw in that tree (`ReadValidation.stageBatch`). Used for one attempt.
  */
private[commit] class IndexStaging(db: GraphDatabase, validation: ReadValidation, bytes: StagedBytes):

  import CommitAttempt.sequentially
  import IndexStaging.IndexWrite

  private given ExecutionContext = db.client.clientContext

  /** The trees batched so far: a tree gets one batch per transaction, which updates each of its nodes once */
  private var staged = Set.empty[IndexRef]

  private def batch(ref: IndexRef, tree: TieredKeyValueList, inserts: List[TKVLInsert], deletes: List[Key])
                   (using Transaction): Future[Unit] =
    staged += ref
    inserts.foreach(i => bytes.add(pairBytes(i.key, i.value)))
    deletes.foreach(k => bytes.add(k.bytes.length))
    validation.stageBatch(ref, tree, inserts, deletes, bytes)

  private def pairBytes(key: Key, value: Value): Long =
    key.bytes.length.toLong + value.bytes.length + Limits.PairOverhead

  /** Checks the keys read in every tree no write of the attempt touched, in a batch of requirements alone */
  def stageReadsElsewhere()(using Transaction): Future[Unit] =
    sequentially((validation.trees -- staged).toVector): ref =>
      ReadValidation.tree(db, ref).flatMap(tree => batch(ref, tree, Nil, Nil))
    .map(_ => ())

  /** Writes ids' entries in the vertex or edge index: a new id's under `DoesNotExist`, an id whose key the attempt
    * read (live or tombstone) at the key's revision as read. An id taken since it was read fails `IdAlreadyInUse`; a
    * key otherwise changed since, a new id's key made a tombstone included, is a collision
    */
  def stageIdIndex(kind: IndexKind, writes: Vector[IndexWrite])(using Transaction): Future[Unit] =
    val ref = IndexRef.Index(kind)
    if writes.isEmpty && !validation.trees.contains(ref) then
      Future.unit
    else
      val inserts = writes.toList.map: w =>
        TKVLInsert(ObjectReads.idKey(w.id), Value(RecordCodec.encode(w.entry)),
          requireDoesNotExist = w.revision.isEmpty, requiredRevision = w.revision)
      db.indexes.tree(kind).flatMap(batch(ref, _, inserts, Nil)).recoverWith:
        case e: KeyAlreadyExists =>
          // The key was absent when read. A live entry now is another transaction's id; a tombstone, an id created
          // and removed since, which the next attempt overwrites at its revision
          val id = GraphId(ByteString.copyFrom(e.key.bytes))
          db.reads.indexEntry(kind, id).flatMap: now =>
            Future.failed:
              if now.flatMap(_.entry.live).isDefined then IdAlreadyInUse(id)
              else Collided("a new id's index key became a tombstone after it was read")
        case _: KeyNotAtRevision => Future.failed(Collided("an index entry changed after it was read"))

  /** Inserts each new id into its label's tree, creating the tree of a label used for the first time, and deletes
    * each removed id from its label's tree. An id removed and created again under one label is one insert, which
    * replaces its entry. A label another transaction used first since it was read is a collision: the next attempt
    * finds its tree
    *
    * @param kind the vertex or edge label index
    * @param inserts the label, id and entry (pointer and creating token) of each new vertex or edge
    * @param deletes the label and id of each removed vertex or edge
    */
  def stageLabels(kind: IndexKind, hosts: Map[String, Option[KeyValueObjectPointer]],
                  inserts: Vector[(String, GraphId, LabelEntry)], deletes: Vector[(String, GraphId)])
                 (using Transaction): Future[Unit] =
    val labels = (inserts.map(_._1) ++ deletes.map(_._1)).distinct
    val insertsByLabel = inserts.groupMap(_._1)(e => ObjectReads.idKey(e._2) -> Value(RecordCodec.encode(e._3)))
    val deletesByLabel = deletes.groupMap(_._1)(e => ObjectReads.idKey(e._2))

    sequentially(labels): label =>
      val puts = insertsByLabel.getOrElse(label, Vector())
      val removes = deletesByLabel.getOrElse(label, Vector()).filterNot(k => puts.exists(_._1 == k))
      hosts(label) match
        case Some(host) =>
          db.indexes.labelTree(host)
            .flatMap(batch(IndexRef.LabelTree(host), _, puts.toList.map((k, v) => TKVLInsert(k, v)), removes.toList))
            .map(_ => None)
        case None if removes.nonEmpty =>
          Future.failed(Collided("the label tree of a removed vertex or edge was not found"))
        case None =>
          // The new host holds its entries in nodes, and the tree's first entry in the index points to it
          puts.foreach((k, v) => bytes.add(pairBytes(k, v)))
          db.indexes.newLabelHost(puts.toMap).map: host =>
            Some(TKVLInsert(ObjectReads.labelKey(label), Value(host.toArray), requireDoesNotExist = true))
    .flatMap: newLabels =>
      val ref = IndexRef.Index(kind)
      if newLabels.flatten.isEmpty && !validation.trees.contains(ref) then
        Future.unit
      else
        db.indexes.tree(kind).flatMap(batch(ref, _, newLabels.flatten.toList, Nil)).recoverWith:
          case _: KeyAlreadyExists => Future.failed(Collided("a label's first use lost to another transaction's"))

private[commit] object IndexStaging:

  /** An entry written for `id` in the vertex or edge index.
    *
    * @param revision the revision of the id's key as read, None if the index did not hold it
    */
  final case class IndexWrite(id: GraphId, entry: IndexEntry, revision: Option[ObjectRevision])
