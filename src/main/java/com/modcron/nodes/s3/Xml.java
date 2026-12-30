// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.s3;

import com.modcron.node.NodeError;
import java.io.StringReader;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;
import javax.xml.stream.XMLStreamException;
import javax.xml.stream.XMLStreamReader;

/** Reads the XML an S3 service answers a list with. No DTD and no external entity is ever read. */
final class Xml {
  private Xml() {}

  private static XMLInputFactory factory() {
    XMLInputFactory f = XMLInputFactory.newFactory();
    f.setProperty(XMLInputFactory.SUPPORT_DTD, false);
    f.setProperty(XMLInputFactory.IS_SUPPORTING_EXTERNAL_ENTITIES, false);
    f.setProperty(XMLInputFactory.IS_COALESCING, true);
    return f;
  }

  /** The words for an answer whose root element is not the one the call is answered with. */
  private static String unexpected(String root, String wanted) {
    return root.equalsIgnoreCase("html")
        ? S3Api.SERVICE + " answered with a web page, not " + wanted + " (check the endpoint of the S3 storage service)"
        : S3Api.SERVICE + " answered with something that is not " + wanted + " (it begins with <" + Support.cut(root, 40) + ">)";
  }

  /** Null if the answer is blank or its root element is {@code root}; else the words for what came instead. */
  static String refusal(String xml, String root, String wanted) {
    // a long copy or end of an upload may send white space first to keep the connection open, and a
    // reader fails on anything before the XML declaration: the write it confirms was made
    int from = 0;
    while (from < xml.length() && (Character.isWhitespace(xml.charAt(from)) || xml.charAt(from) == '\uFEFF')) {
      from++;
    }
    if (from == xml.length()) {
      return null; // no body at all: some S3-compatible services confirm a write so
    }
    try {
      XMLStreamReader r = factory().createXMLStreamReader(new StringReader(xml.substring(from)));
      while (r.hasNext()) {
        if (r.next() == XMLStreamConstants.START_ELEMENT) {
          return r.getLocalName().equals(root) ? null : unexpected(r.getLocalName(), wanted);
        }
      }
    } catch (XMLStreamException e) {
      // no element can be read: said below
    }
    return S3Api.SERVICE + " answered with something that is not " + wanted;
  }

  /** A ListObjectsV2 answer asked for with {@code encoding-type=url}. */
  static S3Api.Listing listing(String xml) throws NodeError {
    List<S3Api.Entry> objects = new ArrayList<>();
    List<String> prefixes = new ArrayList<>();
    boolean truncated = false;
    String next = null;
    boolean urlEncoded = false;
    try {
      XMLStreamReader r = factory().createXMLStreamReader(new StringReader(xml));
      List<String> path = new ArrayList<>();
      String key = null;
      long size = 0;
      String modified = null;
      String etag = null;
      String storage = null;
      StringBuilder text = new StringBuilder();
      while (r.hasNext()) {
        int e = r.next();
        if (e == XMLStreamConstants.START_ELEMENT) {
          path.add(r.getLocalName());
          if (path.size() == 1 && !path.get(0).equals("ListBucketResult")) {
            // a maintenance or sign-in page is often well formed: read on, it is an empty bucket
            throw new NodeError(unexpected(path.get(0), "a list"));
          }
          text.setLength(0);
          if (path.size() == 2 && path.get(1).equals("Contents")) {
            key = null;
            size = 0;
            modified = null;
            etag = null;
            storage = null;
          }
        } else if (e == XMLStreamConstants.CHARACTERS) {
          text.append(r.getText());
        } else if (e == XMLStreamConstants.END_ELEMENT) {
          String name = path.remove(path.size() - 1);
          String t = text.toString();
          text.setLength(0);
          if (path.size() == 1) {
            switch (name) {
              case "IsTruncated" -> truncated = t.strip().equalsIgnoreCase("true");
              case "NextContinuationToken" -> next = t;
              case "EncodingType" -> urlEncoded = t.strip().equalsIgnoreCase("url");
              default -> {}
            }
          } else if (path.size() == 2 && path.get(1).equals("Contents")) {
            switch (name) {
              case "Key" -> key = t;
              case "Size" -> size = parse(t);
              case "LastModified" -> modified = t.strip();
              case "ETag" -> etag = S3Api.unquote(t);
              case "StorageClass" -> storage = t.strip();
              default -> {}
            }
          } else if (path.size() == 2 && path.get(1).equals("CommonPrefixes") && name.equals("Prefix")) {
            prefixes.add(t);
          }
          if (path.size() == 1 && name.equals("Contents") && key != null) {
            objects.add(new S3Api.Entry(key, size, modified, etag, storage));
          }
        }
      }
      r.close();
    } catch (XMLStreamException e) {
      throw new NodeError(
          S3Api.SERVICE + "'s list answer could not be read (" + Support.cut(String.valueOf(e.getMessage()), 120).replaceAll("\\s+", " ") + ")");
    }
    if (urlEncoded) { // the service applied the encoding we asked for: keys and prefixes are encoded
      List<S3Api.Entry> plain = new ArrayList<>();
      for (S3Api.Entry o : objects) {
        plain.add(new S3Api.Entry(decode(o.key()), o.size(), o.lastModified(), o.etag(), o.storageClass()));
      }
      objects = plain;
      List<String> decoded = new ArrayList<>();
      for (String s : prefixes) {
        decoded.add(decode(s));
      }
      prefixes = decoded;
    }
    return new S3Api.Listing(objects, prefixes, truncated, next);
  }

  private static long parse(String t) {
    try {
      return Long.parseLong(t.strip());
    } catch (NumberFormatException e) {
      return 0;
    }
  }

  private static String decode(String s) {
    return URLDecoder.decode(s, StandardCharsets.UTF_8);
  }
}
