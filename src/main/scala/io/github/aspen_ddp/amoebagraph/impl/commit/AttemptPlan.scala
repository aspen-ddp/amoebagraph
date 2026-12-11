package io.github.aspen_ddp.amoebagraph.impl.commit

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{Edge, GraphId, IndexedElement}
import io.github.aspen_ddp.amoebagraph.impl.{LabelHost, ReadEdge, ReadIndexEntry, ReadNode, ReadTree, ReadVertex, RemovalRegister}
import io.github.aspen_ddp.amoebagraph.impl.index.{HeldEntry, IndexDefinition, IndexKeys, LabelIndexes}
import io.github.aspen_ddp.amoebagraph.impl.plan.{PropertyPlan, ValueDecision}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeCopy, PropertySet, StoredValue}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, ObjectPointer,
  ObjectRefcount, ObjectRevision}

import java.util.UUID

import scala.util.control.NoStackTrace

/** One vertex's or edge's property change as planned.
  *
  * @param existing the property set as read, None for a vertex or edge the transaction creates
  * @param changes the new value of each changed key; None removes the key
  * @param current the stored values the planner was given
  * @param freed the large-value objects the change frees, with their refcounts as read
  */
final case class PropertiesPlan(existing: Option[PropertySet], changes: Map[String, Option[ByteString]],
                                current: Map[String, StoredValue], plan: PropertyPlan,
                                freed: List[(DataObjectPointer, ObjectRefcount)]):
  /** Whether any property is set or removed. Setting a key to the value it has still counts */
  def changesProperties: Boolean =
    plan.removed.nonEmpty || plan.entries.exists((_, d) => !d.isInstanceOf[ValueDecision.Keep])

  /** Whether the properties were already in a tree */
  def inTree: Boolean = existing.exists(_.isInstanceOf[PropertySet.Tree])

  /** Whether the change is written into an existing property tree */
  def writesTree: Boolean = inTree && changesProperties

/** A vertex's edge copies in one direction, as an attempt read them */
enum CopiesRead:
  /** Embedded in the vertex record; none for a vertex the transaction creates */
  case Embedded(edges: Vector[EdgeCopy])
  /** In the overflow list starting at `head`. `nodes` are the nodes read, head first: as far as the node holding the
    * last copy the plan looks for, at least the head when edges are added to the list, and none when the plan needs
    * nothing from it
    */
  case Listed(head: Option[DataObjectPointer], nodes: Vector[ReadNode])

  def copies: Vector[EdgeCopy] = this match
    case Embedded(edges) => edges
    case Listed(_, nodes) => nodes.flatMap(_.node.edges)

/** The objects a vertex's or an edge's property set holds, as read for their deletion: its tree, and its large values
  * with their refcounts
  */
final case class OwnedObjects(tree: Option[ReadTree], large: Vector[(DataObjectPointer, ObjectRefcount)]):
  def count: Int = tree.fold(0)(t => 1 + t.nodes.size) + large.size

/** A vertex's removal as planned: the vertex as read, its key's entry in the vertex index, every node of both its
  * overflow lists, its copies but the dangling ones (whose other end's durable removal runs; they go with the vertex's
  * objects, their edges left to that removal) and what its properties hold
  */
final case class VertexRemoval(read: ReadVertex, index: ReadIndexEntry, nodes: Vector[ReadNode], out: Vector[EdgeCopy],
                               in: Vector[EdgeCopy], props: OwnedObjects):
  def id: GraphId = read.record.id

/** A vertex's durable removal as planned: the vertex as read and its key's entry in the vertex index. The commit
  * tombstones the entry, removes the vertex's label entry, adds the vertex to the removal register and enrols the task
  * that removes its edges and then its objects (`VertexCleanupTask`). Its objects stay, but for its copies of the edges
  * the transaction names, which it removes inline: `out` and `in` hold its copies as far as read for those
  */
final case class DurableRemoval(read: ReadVertex, index: ReadIndexEntry,
                                out: CopiesRead = CopiesRead.Embedded(Vector()),
                                in: CopiesRead = CopiesRead.Embedded(Vector())):
  def id: GraphId = read.record.id

/** An edge's removal as planned: the edge, its key's entry in the edge index, what its properties hold, which both
  * copies share and which are deleted once, and the copy as read (in its outgoing vertex, or in a vertex removed
  * inline with it)
  */
final case class EdgeRemoval(edge: Edge, index: ReadIndexEntry, props: OwnedObjects, copy: EdgeCopy):
  /** Every property the edge holds, as read: embedded in the copy, or in its property tree, read whole */
  def held: Map[String, StoredValue] = copy.properties match
    case PropertySet.Embedded(entries) => entries
    case PropertySet.Tree(_) => props.tree.fold(Map())(_.values)

/** One vertex's change as planned.
  *
  * @param read the vertex as read, None if it did not exist
  * @param index the vertex's entry in the vertex index as read, a tombstone included, when the change writes it (it
  *              creates or removes the vertex)
  * @param out its outgoing copies as read; the same form as `in`. None for a vertex the change creates or removes
  * @param removal the vertex as read, when the change removes it inline: with its objects and edges
  * @param durable the vertex as read, when the change removes it durably
  */
final case class VertexPlan(change: VertexChange, read: Option[ReadVertex], index: Option[ReadIndexEntry],
                            props: PropertiesPlan, out: CopiesRead, in: CopiesRead, removal: Option[VertexRemoval],
                            durable: Option[DurableRemoval] = None):
  /** The vertex as read, unless the transaction creates or removes it */
  def existing: Option[ReadVertex] =
    if change.created.isDefined || change.removesExisting then None else read

  /** Whether the change writes the vertex's index entry: it creates or removes the vertex */
  def writesIndex: Boolean = change.created.isDefined || change.removesExisting

  /** Whether the change writes objects that exist, at their revisions as read: the vertex, its property tree, the
    * head of an overflow list receiving edges, the vertex or nodes losing copies, the objects of a removed vertex, or
    * an existing index key (a tombstone over a removed vertex, a new vertex over a tombstone). An existing vertex, or
    * overflow node, whose edge copies are rewritten is counted by that edge's `writesExisting`
    */
  def writesExisting: Boolean =
    existing.isDefined && (props.changesProperties || change.addsEdges || change.removesCopies) ||
      (writesIndex && index.isDefined)

/** One edge's change as planned.
  *
  * @param found the edge as read, when an operation names it and it exists
  * @param index the edge's entry in the edge index as read, a tombstone included, when the change writes it (it
  *              creates or removes the edge)
  * @param removal the edge as read, when the change removes it
  */
final case class EdgePlan(change: EdgeChange, found: Option[ReadEdge], index: Option[ReadIndexEntry],
                          props: PropertiesPlan, removal: Option[EdgeRemoval]):

  /** Whether both copies are written with the edge's properties: a new edge's, and an existing edge's whose embedded
    * properties change. A change inside an existing shared tree writes only the tree
    */
  def writesCopies: Boolean =
    change.created.isDefined || (!change.removesExisting && props.changesProperties && !props.inTree)

  /** Whether the change writes the edge's index entry: it creates or removes the edge */
  def writesIndex: Boolean = change.created.isDefined || change.removesExisting

  /** Whether the change writes objects that exist: both endpoint vertices or the overflow nodes holding the copies,
    * the edge's property tree, or an existing index key (as for vertices)
    */
  def writesExisting: Boolean =
    (change.created.isEmpty && !change.removesExisting && props.changesProperties) || (writesIndex && index.isDefined)

/** One vertex's or edge's change in one property index, of label `label`: the entry of its old value goes, and one of
  * its new value comes. old/new are the raw values; None: the vertex or edge did not / will not hold the key. One the
  * transaction removes and creates again has two: its removal, under the label read, and its creation
  *
  * @param token the creating token of a vertex or edge that exists (or is removed), which its entries hold; None for
  *              one the transaction creates, whose creating token is the commit's
  * @param oldEntry for a unique index, the entry of the old value's key (a vertex's or an edge's, as the index's
  *                 element) and the key's revision, as read; None when the key was absent or there is no old value
  * @param newEntry for a unique index, the entry of the new value's key and the key's revision, as read; None when
  *                 the key was absent or there is no new value
  * @param oldRevision for a non-unique index, the revision of the old value's key (`oldKey`) as read; None when the
  *                    key was absent or there is no old value
  * @param element whether `id` is a vertex's or an edge's, the index one of the label's vertices or edges
  * @param ends for an edge, its outgoing and incoming vertices' ids: a new entry names them
  */
final case class IndexChange(definition: IndexDefinition, label: String, id: GraphId,
                             oldValue: Option[ByteString], newValue: Option[ByteString],
                             token: Option[UUID] = None,
                             oldEntry: Option[(HeldEntry, ObjectRevision)] = None,
                             newEntry: Option[(HeldEntry, ObjectRevision)] = None,
                             oldRevision: Option[ObjectRevision] = None,
                             element: IndexedElement = IndexedElement.Vertex,
                             ends: Option[(GraphId, GraphId)] = None):
  /** The creating token of the vertex's new entry: its own, or the commit's for a vertex the commit creates */
  def entryToken(commitToken: UUID): UUID = token.getOrElse(commitToken)

  /** The key of the old value's entry, as the index keys it */
  def oldKey: Option[Key] = oldValue.map(keyOf)

  /** The key of the new value's entry, as the index keys it */
  def newKey: Option[Key] = newValue.map(keyOf)

  private def keyOf(value: ByteString): Key =
    if definition.unique then IndexKeys.uniqueKey(value) else IndexKeys.entryKey(value, id)

  /** The old value's unique key, with its revision as read, when the entry there names this vertex or edge as read
    * (its id and creating token): the key the change deletes. Another's entry there is left alone
    */
  def ownedOldKey: Option[(Key, ObjectRevision)] =
    for
      value <- oldValue
      (entry, revision) <- oldEntry
      if entry.id == id && token.contains(entry.token)
    yield
      IndexKeys.uniqueKey(value) -> revision

/** What must stay as a durable removal read it for the index entries it deletes to be all the vertex has: a durable
  * removal writes neither the vertex nor its property tree, which a racing change of an indexed value writes
  */
enum IndexLock:
  /** The vertex, or the property tree node holding (or that would hold) an indexed key, at its revision as read */
  case Object(pointer: ObjectPointer, revision: ObjectRevision)
  /** A property tree with no node, at its root key's revision as read: its first insert rewrites the key */
  case EmptyTree(host: KeyValueObjectPointer, rootRevision: ObjectRevision)

/** An attempt's reads and plans.
  *
  * @param vertexLabelHosts the host of each label of a new or removed vertex, with its label key's revision as read;
  *                         None for a label not used yet
  * @param edgeLabelHosts the same for each label of a new or removed edge
  * @param register the removal register as the attempt read it: whenever an operation names an edge or removes a
  *                 vertex
  * @param catalog the index catalog's key of each label of a vertex or edge the plan adds, removes or whose
  *                properties it changes, by element and label, as read; the commit guards each at its revision as
  *                read, or absent
  * @param indexChanges each vertex's and edge's change in each index of its label that commits maintain (Building or
  *                     Ready), only those whose old and new values differ
  * @param vertexIndexGuards the revision of the vertex index key, as read, of each vertex that exists, is not removed
  *                          and has index changes: the commit guards it there, shared, so a durable removal of the
  *                          vertex, which tombstones the key and writes nothing else a property change writes,
  *                          collides with the change rather than leave an entry of a removed vertex
  * @param edgeIndexGuards the revision of the edge index key, as read, of each edge that exists, is not removed and
  *                        has index changes: the commit guards it there, shared, so its removal or its durable
  *                        cleanup, which tombstone the key, collide with the change rather than leave an entry of a
  *                        removed edge
  * @param indexLocks the objects holding the indexed values of each vertex removed durably, as read: the commit
  *                   shared-locks them, so a change of those values racing the removal collides with it
  */
final case class AttemptPlan(vertices: Vector[VertexPlan], edges: Vector[EdgePlan],
                             vertexLabelHosts: Map[String, Option[LabelHost]],
                             edgeLabelHosts: Map[String, Option[LabelHost]],
                             register: Option[RemovalRegister] = None,
                             catalog: Map[(IndexedElement, String), LabelIndexes] = Map(),
                             indexChanges: Vector[IndexChange] = Vector(),
                             vertexIndexGuards: Map[GraphId, ObjectRevision] = Map(),
                             indexLocks: Vector[IndexLock] = Vector(),
                             edgeIndexGuards: Map[GraphId, ObjectRevision] = Map()):
  /** Whether any object that exists is written. Exact: the commit's pin depends on it */
  def writesExisting: Boolean = vertices.exists(_.writesExisting) || edges.exists(_.writesExisting)

  /** The copy is dangling: its other end's durable removal runs. It belongs to that removal's task, which alone removes
    * it, so the commit neither removes nor rewrites it, though it shares its id with an edge the commit changes
    */
  def dangling(copy: EdgeCopy): Boolean = register.exists(_.dangling(copy))

  /** The property changes written into existing trees */
  def treeWrites: Vector[PropertiesPlan] = (vertices.map(_.props) ++ edges.map(_.props)).filter(_.writesTree)

/** The attempt found it raced another transaction: a fresh attempt may commit */
private[amoebagraph] final class Collided(reason: String) extends Exception(reason) with NoStackTrace
