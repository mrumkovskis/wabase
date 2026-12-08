package org.wabase

import io.bullet.borer._
import io.bullet.borer.derivation.MapBasedCodecs._
import io.bullet.borer.Codec
import org.tresql.ast._
import org.tresql.metadata.{Par, Procedure, ReturnType}
import CompilerAst._
import org.wabase.AppMetadata.Action.{Cmd, ConfType, FoldOp, Op, OpResultType, SetHttpHeadersOp, Step, ValueConcats, VariableTransform}
import org.wabase.AppMetadata.{Action, DbAccessKey}

object CacheIo {
  implicit      val tableColDefCodec:   Codec[TableColDef]    = deriveCodec    [TableColDef]
  implicit lazy val exprTypeCodec:      Codec[ExprType]       = deriveCodec    [ExprType]
  implicit lazy val parCodec:           Codec[Par]            = deriveCodec    [Par]
  implicit lazy val returnTypeCodec:    Codec[ReturnType]     = deriveAllCodecs[ReturnType]
  implicit lazy val procedureCodec:     Codec[Procedure]      = deriveCodec    [Procedure]
  implicit lazy val dbCodec:            Codec[Db]             = deriveCodec    [Db]
  implicit lazy val joinCodec:          Codec[Join]           = deriveCodec    [Join]          // TODO
  implicit lazy val objCodec:           Codec[Obj]            = deriveCodec    [Obj]           // TODO
  implicit lazy val tableDefCodec:      Codec[TableDef]       = deriveCodec    [TableDef]      // TODO
  implicit lazy val identCodec:         Codec[Ident]          = deriveCodec    [Ident]         // TODO
  implicit lazy val arrCodec:           Codec[Arr]            = deriveCodec    [Arr]           // TODO
  implicit lazy val colCodec:           Codec[Col]            = deriveCodec    [Col]           // TODO
  implicit lazy val colsCodec:          Codec[Cols]           = deriveCodec    [Cols]          // TODO
  implicit lazy val deleteCodec:        Codec[Delete]         = deriveCodec    [Delete]        // TODO
  implicit lazy val distinctCodec:      Codec[Distinct]       = deriveCodec    [Distinct]      // TODO
  implicit lazy val colDefCodec:        Codec[ColDef]         = deriveCodec    [ColDef]        // TODO
  implicit lazy val insertCodec:        Codec[Insert]         = deriveCodec    [Insert]        // TODO
  implicit lazy val insertCfl:          Codec[InsertConflict] = deriveCodec    [InsertConflict]// TODO
  implicit lazy val insertCflAct:       Codec[InsertConflictAction] = deriveCodec    [InsertConflictAction]// TODO
  implicit lazy val insertCflTrg:       Codec[InsertConflictTarget] = deriveCodec    [InsertConflictTarget]// TODO
  implicit lazy val updateCodec:        Codec[Update]         = deriveCodec    [Update]        // TODO
  implicit lazy val withTableDefCodec:  Codec[WithTableDef]   = deriveCodec    [WithTableDef]  // TODO
  implicit lazy val dmlDefBaseCodec:    Codec[DMLDefBase]     = deriveAllCodecs[DMLDefBase]    // TODO
  implicit lazy val ordColCodec:        Codec[OrdCol]         = deriveCodec    [OrdCol]        // TODO
  implicit lazy val ordCodec:           Codec[Ord]            = deriveCodec    [Ord]           // TODO
  implicit lazy val funCodec:           Codec[Fun]            = deriveCodec    [Fun]           // TODO
  implicit lazy val funDefCodec:        Codec[FunDef]         = deriveCodec    [FunDef]        // TODO
  implicit lazy val filtersCodec:       Codec[Filters]        = deriveCodec    [Filters]       // TODO
  implicit lazy val grpCodec:           Codec[Grp]            = deriveCodec    [Grp]           // TODO
  implicit lazy val queryCodec:         Codec[Query]          = deriveCodec    [Query]         // TODO
  implicit lazy val binOpCodec:         Codec[BinOp]          = deriveCodec    [BinOp]         // TODO
  implicit lazy val selectDefBaseCodec: Codec[SelectDefBase]  = deriveAllCodecs[SelectDefBase] // TODO
  // borer deriveAllCodecs emits dead type-pattern cases under this multi-parent sealed ADT
  @annotation.nowarn("msg=unreachable")
  implicit lazy val sqlDefBaseCodec:    Codec[SQLDefBase]     = deriveAllCodecs[SQLDefBase]    // TODO
  // define explicitly empty transformer exp codec since it cannot be derived
  implicit lazy val transformerExpCodec: Codec[TransformerExp] = Codec(
    new Encoder[TransformerExp] {
      override def write(w: Writer, value: TransformerExp): Writer = ???
    },
    new Decoder[TransformerExp] {
      override def read(r: Reader): TransformerExp = ???
    }
  )
  implicit lazy val expCodec:           Codec[Exp]            = deriveAllCodecs[Exp]
  implicit lazy val varCodec:           Codec[Variable]       = deriveCodec    [Variable]

  implicit val dbAccessKeyCodec: Codec[DbAccessKey] = deriveCodec[DbAccessKey]
  implicit val varConcatCodec: Codec[ValueConcats] = deriveCodec[ValueConcats]
  implicit val varTransformCodec: Codec[VariableTransform] = deriveCodec[VariableTransform]
  implicit val opResultTypeCodec: Codec[OpResultType] = deriveAllCodecs[OpResultType]
  implicit val foldOpCodec: Codec[FoldOp] = deriveCodec[FoldOp]
  implicit val emailAttachmentCodec: Codec[Action.Email.Attachment] = deriveCodec[Action.Email.Attachment]
  implicit val trUriCodec: Codec[TresqlUri.Tresql] = deriveCodec[TresqlUri.Tresql]
  implicit val confTypeCodec: Codec[ConfType] = deriveAllCodecs[ConfType]
  implicit val cmdCodec: Codec[Cmd] = deriveCodec[Cmd]
  // for codecs below must specify type explicitly for derive macro to work
  implicit lazy val opCodec: Codec[Op] = deriveAllCodecs[Op]
  implicit lazy val tresqlCodec: Codec[Action.Tresql] = deriveCodec[Action.Tresql]
  implicit lazy val headerOpCodec: Codec[SetHttpHeadersOp] = deriveAllCodecs[SetHttpHeadersOp]
  implicit lazy val stepCodec: Codec[Step] = deriveAllCodecs[Step]
  implicit lazy val actionCodec: Codec[Action] = deriveCodec[Action]
}
