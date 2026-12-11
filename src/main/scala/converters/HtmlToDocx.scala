package org.wabase

import org.docx4j.convert.in.xhtml.XHTMLImporterImpl
import org.docx4j.openpackaging.packages.WordprocessingMLPackage
import org.jsoup.Jsoup
import org.jsoup.nodes.Document.OutputSettings.Syntax
import org.jsoup.nodes.Entities.EscapeMode

import java.io.ByteArrayOutputStream

/** HTML, XHTML, or other text in, DOCX bytes out. */
object ToDocxConverter {
  def convert(s: String): Array[Byte] = {
    val xhtml = xhtmlOf(s)
    val pkg = WordprocessingMLPackage.createPackage()
    val importer = new XHTMLImporterImpl(pkg)
    // Stylesheets, images, and fonts are not fetched from http or file URLs. data: images stay.
    importer.setExternalResourcesAllowed(false)
    pkg.getMainDocumentPart.getContent.addAll(importer.convert(xhtml, null))
    val out = new ByteArrayOutputStream
    pkg.save(out)
    out.toByteArray
  }

  /** jsoup turns loose HTML and plain text into the well-formed XHTML ImportXHTML reads. */
  private def xhtmlOf(s: String): String = {
    val doc = Jsoup.parse(if (s == null) "" else s)
    doc.outputSettings().syntax(Syntax.xml).escapeMode(EscapeMode.xhtml)
    doc.html()
  }
}
