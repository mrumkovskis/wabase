package org.wabase

import org.apache.pekko.http.scaladsl.testkit.ScalatestRouteTest
import org.mojoz.querease.TresqlMetadata
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.{AnyFlatSpec => FlatSpec}
import org.scalatest.matchers.should.Matchers
import org.tresql.ThreadLocalResources
import org.wabase.AppMetadata.DbAccessKey
import org.wabase.ds.ConnectionPools.DEFAULT_CP
import org.wabase.ds.{ConnectionPools, PoolName, QueryTimeout}

class MultiPoolTest extends FlatSpec with Matchers with ScalatestRouteTest with BeforeAndAfterAll {
  behavior of "dbUse() and transaction()"

  implicit val queryTimeout: QueryTimeout = QueryTimeout(10)

  val db = new DbAccess with QuereaseProvider with Loggable {
    override implicit val tresqlResources: ThreadLocalResources = new ThreadLocalResources {
      override def initResourcesTemplate = super.initResourcesTemplate
    }
    override protected def tresqlMetadata: TresqlMetadata = null
    override protected def initQuerease: AppQuerease = null
    override protected def initQuereaseIo: AppQuereaseIo[Dto] = null
  }

  import db._

  override def beforeAll() = {
    DbDrivers.loadDrivers
    transaction {
      val statement = db.tresqlResources.conn.createStatement
      statement execute """ALTER SCHEMA PUBLIC RENAME TO TEST1"""
      statement.close()
    }(implicitly[QueryTimeout], pool = PoolName("test1"), Nil)
    transaction {
      val statement = db.tresqlResources.conn.createStatement
      statement execute """ALTER SCHEMA PUBLIC RENAME TO TEST2"""
      statement.close()
    }(implicitly[QueryTimeout], pool = PoolName("test2"), Nil)
  }

  it should "work with default pool" in {
    implicit val pool = DEFAULT_CP
    implicit val extraDb: Seq[DbAccessKey] = Nil
    db.tresqlResources.conn should be(null)
    dbUse{
      db.tresqlResources.conn should not be(null)
    }
    db.tresqlResources.conn should be(null)
    transaction{
      db.tresqlResources.conn should not be(null)
    }
    db.tresqlResources.conn should be(null)
  }

  it should "work with implicit pool name" in {
    {
      implicit val pool = PoolName("test1")
      implicit val extraDb: Seq[DbAccessKey] = Nil
      db.tresqlResources.conn should be(null)
      dbUse{
        db.tresqlResources.conn should not be(null)
        db.tresqlResources.conn.getSchema should be("TEST1")
      }
      db.tresqlResources.conn should be(null)
      transaction{
        db.tresqlResources.conn should not be(null)
        db.tresqlResources.conn.getSchema should be("TEST1")
      }
      db.tresqlResources.conn should be(null)
    }
    {
      implicit val pool = PoolName("test2")
      implicit val extraDb: Seq[DbAccessKey] = Nil
      db.tresqlResources.conn should be(null)
      dbUse{
        db.tresqlResources.conn should not be(null)
        db.tresqlResources.conn.getSchema should be("TEST2")
      }
      db.tresqlResources.conn should be(null)
      transaction{
        db.tresqlResources.conn should not be(null)
        db.tresqlResources.conn.getSchema should be("TEST2")
      }
      db.tresqlResources.conn should be(null)
    }
  }

  it should "keep connection for nested calls" in {
    implicit val pool = PoolName("test1")
    implicit val extraDb: Seq[DbAccessKey] = Nil
    db.tresqlResources.conn should be(null)
    dbUse{
      val con = db.tresqlResources.conn
      dbUse{
        db.tresqlResources.conn should be(con)
      }
      transaction{
        db.tresqlResources.conn should be(con)
      }
    }
    transaction{
      val con = db.tresqlResources.conn
      dbUse{
        db.tresqlResources.conn should be(con)
      }
      transaction{
        db.tresqlResources.conn should be(con)
      }
    }
  }

  it should "open connection if nested call is from different pool" in {
    implicit val pool = PoolName("test1")
    implicit val extraDb: Seq[DbAccessKey] = Nil
    db.tresqlResources.conn should be(null)
    dbUse{
      db.tresqlResources.conn.getSchema should be("TEST1")

      dbUse{
        db.tresqlResources.conn.getSchema should be("TEST2")
      }(implicitly[QueryTimeout], pool = PoolName("test2"), extraDb = extraDb)

      db.tresqlResources.conn.getSchema should be("TEST1")

      transaction{
        db.tresqlResources.conn.getSchema should be("TEST2")
      }(implicitly[QueryTimeout], pool = PoolName("test2"), extraDb = extraDb)

      db.tresqlResources.conn.getSchema should be("TEST1")
    }
    db.tresqlResources.conn should be(null)

    transaction{
      db.tresqlResources.conn.getSchema should be("TEST1")

      dbUse{
        db.tresqlResources.conn.getSchema should be("TEST2")
      }(implicitly[QueryTimeout], pool = PoolName("test2"), extraDb = extraDb)

      db.tresqlResources.conn.getSchema should be("TEST1")

      transaction{
        db.tresqlResources.conn.getSchema should be("TEST2")
      }(implicitly[QueryTimeout], pool = PoolName("test2"), extraDb = extraDb)

      db.tresqlResources.conn.getSchema should be("TEST1")
    }
    db.tresqlResources.conn should be(null)

  }

  it should "handle multiple levels of nested calls" in {
    implicit val pool = DEFAULT_CP
    implicit val extraDb: Seq[DbAccessKey] = Nil
    db.tresqlResources.conn should be(null)

    transaction{
      db.tresqlResources.conn.getSchema should be("PUBLIC")

      dbUse{
        db.tresqlResources.conn.getSchema should be("TEST2")

        transaction{
          db.tresqlResources.conn.getSchema should be("TEST1")
        }(implicitly[QueryTimeout], pool = PoolName("test1"), extraDb = extraDb)

        db.tresqlResources.conn.getSchema should be("TEST2")
      }(implicitly[QueryTimeout], pool = PoolName("test2"), extraDb = extraDb)


      db.tresqlResources.conn.getSchema should be("PUBLIC")
    }

    db.tresqlResources.conn should be(null)

    transaction{
      db.tresqlResources.conn.getSchema should be("PUBLIC")
      val publicCon = db.tresqlResources.conn
      dbUse{
        db.tresqlResources.conn.getSchema should be("PUBLIC")
        db.tresqlResources.conn should be(publicCon)

        transaction{
          db.tresqlResources.conn.getSchema should be("TEST1")
        }(implicitly[QueryTimeout], pool = PoolName("test1"), extraDb = extraDb)

        db.tresqlResources.conn.getSchema should be("PUBLIC")
        db.tresqlResources.conn should be(publicCon)
      }

      db.tresqlResources.conn.getSchema should be("PUBLIC")
      db.tresqlResources.conn should be(publicCon)
    }

    db.tresqlResources.conn should be(null)
  }

  behavior of "transaction and transactionNew"

  it should "work with transaction in transaction" in {
    implicit val pool = DEFAULT_CP
    implicit val extraDb: Seq[DbAccessKey] = Nil
    transaction{
      val publicCon = db.tresqlResources.conn
      transaction{
        db.tresqlResources.conn should be(publicCon)
      }
    }
  }

  it should "work with transactionNew in transaction" in {
    implicit val pool = DEFAULT_CP
    implicit val extraDb: Seq[DbAccessKey] = Nil
    transaction {
      val publicCon = db.tresqlResources.conn
      transactionNew {
        db.tresqlResources.conn should not be (publicCon)
      }
    }
  }

  it should "work with transactionNew in transactionNew" in {
    implicit val pool = DEFAULT_CP
    implicit val extraDb: Seq[DbAccessKey] = Nil
    transactionNew {
      val publicCon = db.tresqlResources.conn
      transactionNew {
        db.tresqlResources.conn should not be (publicCon)
      }
    }
  }

  it should "work with transaction in transactionNew" in {
    implicit val pool = DEFAULT_CP
    implicit val extraDb: Seq[DbAccessKey] = Nil
    transactionNew {
      val publicCon = db.tresqlResources.conn
      transaction {
        db.tresqlResources.conn should be(publicCon)
      }
    }
  }

  it should "keep connected for nested dbUse" in {
    implicit val pool = DEFAULT_CP
    implicit val extraDb: Seq[DbAccessKey] = Nil
    transaction{
      val publicCon = db.tresqlResources.conn
      dbUse{
        db.tresqlResources.conn should be(publicCon)
      }
    }

    transactionNew{
      val publicCon = db.tresqlResources.conn
      dbUse{
        db.tresqlResources.conn should be(publicCon)
      }
    }
  }

  it should "use connection from dbUse when required" in {
    implicit val pool = DEFAULT_CP
    implicit val extraDb: Seq[DbAccessKey] = Nil
    dbUse {
      val publicCon = db.tresqlResources.conn
      transaction {
        db.tresqlResources.conn should be(publicCon)
      }
    }

    dbUse {
      val publicCon = db.tresqlResources.conn
      transactionNew {
        db.tresqlResources.conn should not be(publicCon)
      }
    }
  }

  behavior of "savepoints"

  it should "roll back and release savepoints" in {
    db.newTransaction(DEFAULT_CP, db.tresqlResources) { res =>
      val statement = res.conn.createStatement
      statement execute "create table savepoint_test(id int)"
      val savepoints = DbAccess.setSavepoints(res)
      savepoints.size should be(1)
      statement execute "insert into savepoint_test values(1)"
      DbAccess.rollbackSavepoints(savepoints)
      val rs = statement executeQuery "select count(*) from savepoint_test"
      rs.next()
      rs.getInt(1) should be(0)
      rs.close()
      DbAccess.releaseSavepoints(DbAccess.setSavepoints(res))
      statement.close()
    }
  }

  it should "not throw if savepoint is invalidated" in {
    db.newTransaction(DEFAULT_CP, db.tresqlResources) { res =>
      // hsqldb invalidates savepoint when it is rolled back to, so release after rollback must not throw
      val rolledBack = DbAccess.setSavepoints(res)
      DbAccess.rollbackSavepoints(rolledBack)
      noException should be thrownBy DbAccess.releaseSavepoints(rolledBack)
      noException should be thrownBy DbAccess.rollbackSavepoints(rolledBack)

      // 'commit' action step invalidates savepoints of try action - neither path may throw
      val committed = DbAccess.setSavepoints(res)
      res.conn.commit()
      noException should be thrownBy DbAccess.rollbackSavepoints(committed)
      noException should be thrownBy DbAccess.releaseSavepoints(committed)
    }
  }

  behavior of "connection pools"

  it should "not open a disabled connection pool" in {
    val pool = PoolName("disabled_pool")
    val ex = the[IllegalArgumentException] thrownBy ConnectionPools(pool)
    ex.getMessage should include("disabled")
  }

  it should "initialize pool later if initialization failed at startup" in {
    implicit val pool = PoolName("late_init")
    implicit val extraDb: Seq[DbAccessKey] = Nil
    an[Exception] should be thrownBy ConnectionPools(pool)
    an[Exception] should be thrownBy dbUse(db.tresqlResources.conn.getSchema)
    // create db so that pool with ifexists=true jdbc url can connect
    java.sql.DriverManager.getConnection("jdbc:hsqldb:mem:late_init", "SA", "").close()
    val ds = ConnectionPools(pool)
    ds should not be null
    ConnectionPools(pool) should be theSameInstanceAs ds
    dbUse(db.tresqlResources.conn.getSchema) should be("PUBLIC")
  }
}
