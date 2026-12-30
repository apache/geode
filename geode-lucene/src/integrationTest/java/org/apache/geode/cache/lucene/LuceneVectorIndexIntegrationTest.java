/*
 * Licensed to the Apache Software Foundation (ASF) under one or more contributor license
 * agreements. See the NOTICE file distributed with this work for additional information regarding
 * copyright ownership. The ASF licenses this file to You under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License. You may obtain a
 * copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */
package org.apache.geode.cache.lucene;

import static org.apache.geode.distributed.ConfigurationProperties.MCAST_PORT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InvalidObjectException;
import java.io.ObjectInputStream;
import java.io.PrintWriter;
import java.io.Serializable;
import java.io.StringReader;
import java.io.StringWriter;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.concurrent.TimeUnit;

import javax.xml.XMLConstants;
import javax.xml.transform.Source;
import javax.xml.transform.stream.StreamSource;
import javax.xml.validation.Schema;
import javax.xml.validation.SchemaFactory;

import jakarta.xml.bind.JAXBContext;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.KnnFloatVectorQuery;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.xml.sax.SAXException;

import org.apache.geode.cache.Cache;
import org.apache.geode.cache.CacheFactory;
import org.apache.geode.cache.CacheXmlException;
import org.apache.geode.cache.Region;
import org.apache.geode.cache.RegionShortcut;
import org.apache.geode.cache.configuration.CacheConfig;
import org.apache.geode.cache.lucene.management.configuration.Index;
import org.apache.geode.internal.cache.xmlcache.CacheXmlGenerator;
import org.apache.geode.internal.config.JAXBService;
import org.apache.geode.pdx.PdxInstance;
import org.apache.geode.pdx.PdxSerializationException;

public class LuceneVectorIndexIntegrationTest {
  private static final String INDEX = "document-index";
  private static final String REGION = "documents";
  private Cache cache;

  @Before
  public void openCache() {
    cache = new CacheFactory().set(MCAST_PORT, "0").setPdxReadSerialized(true).create();
  }

  @After
  public void closeCache() {
    cache.close();
  }

  @Test
  public void publicVectorQueryUsesIndexedPdxValuesAndTracksUpdatesAndDeletes() throws Exception {
    Region<String, PdxInstance> region = createMixedIndex();
    region.put("first", record("first", 1, 0));
    region.put("second", record("second", 0, 1));
    awaitFlush();
    assertThat(vectorKeys()).containsExactly("first");

    region.put("first", record("changed", -1, 0));
    awaitFlush();
    assertThat(vectorKeys()).containsExactly("second");

    region.destroy("second");
    awaitFlush();
    assertThat(vectorKeys()).containsExactly("first");
  }

  @Test
  public void invalidOrMissingVectorUpdatesOtherFieldsAndRemovesOldVector() throws Exception {
    Region<String, PdxInstance> region = createMixedIndex();
    region.put("key", record("original", 1, 0));
    awaitFlush();
    assertThat(vectorKeys()).containsExactly("key");
    assertThat(textKeys("original")).containsExactly("key");

    region.put("key", record("updated", 1));
    awaitFlush();
    assertThat(region.get("key").getField("title")).isEqualTo("updated");
    assertThat(textKeys("original")).isEmpty();
    assertThat(textKeys("updated")).containsExactly("key");
    assertThat(vectorKeys()).isEmpty();

    region.put("key", record("recovered", 1, 0));
    awaitFlush();
    assertThat(vectorKeys()).containsExactly("key");

    region.put("key", record("missing", (float[]) null));
    awaitFlush();
    assertThat(textKeys("recovered")).isEmpty();
    assertThat(textKeys("missing")).containsExactly("key");
    assertThat(vectorKeys()).isEmpty();

    region.put("key", record("recovered", 1, 0));
    awaitFlush();
    assertThat(textKeys("missing")).isEmpty();
    assertThat(textKeys("recovered")).containsExactly("key");
    assertThat(vectorKeys()).containsExactly("key");
  }

  @Test
  public void nonVectorReplacementRemovesVectorIndexedAsTheRegionValue() throws Exception {
    String field = LuceneService.REGION_VALUE_FIELD;
    service().createIndexFactory().addVectorField(field, 2, VectorSimilarityFunction.COSINE)
        .create(INDEX, REGION);
    Region<String, Object> region =
        cache.<String, Object>createRegionFactory(RegionShortcut.PARTITION).create(REGION);
    LuceneQuery<String, Object> query = service().createLuceneQueryFactory().setLimit(1)
        .create(INDEX, REGION, index -> new KnnFloatVectorQuery(field, new float[] {1, 0}, 1));

    region.put("key", new float[] {1, 0});
    awaitFlush();
    assertThat(query.findKeys()).containsExactly("key");

    region.put("key", "plain text");
    awaitFlush();
    assertThat(query.findKeys()).isEmpty();
  }

  @Test
  public void rejectsVectorFieldThatCollidesWithAnInternalNumericPointField() {
    LuceneIndexFactory conflicting = service().createIndexFactory().addField("amount")
        .addVectorField("amount_point", 2, VectorSimilarityFunction.COSINE);

    assertThatThrownBy(() -> conflicting.create(INDEX, REGION))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("conflicts with the numeric point field for 'amount'");

    service().createIndexFactory().addField("amount")
        .addVectorField("embedding", 2, VectorSimilarityFunction.COSINE)
        .create(INDEX, REGION);
    cache.createRegionFactory(RegionShortcut.PARTITION).create(REGION);
    assertThat(service().getIndex(INDEX, REGION).getVectorFields()).containsOnlyKeys("embedding");
  }

  @Test
  public void mixedIndexPreservesVectorDefinitionAfterExportAndReload() throws Exception {
    createMixedIndex();
    LuceneIndex before = service().getIndex(INDEX, REGION);
    assertThat(before.getVectorFields()).containsKey("embedding");

    byte[] xml = export();
    cache.close();
    openCache();
    cache.loadCacheXml(new ByteArrayInputStream(xml));

    LuceneIndex after = service().getIndex(INDEX, REGION);
    assertThat(after.getFieldNames()).containsExactly("title");
    assertThat(after.getVectorFields()).containsEntry("embedding",
        new VectorIndexMetadata("embedding", 2, VectorSimilarityFunction.COSINE));
    cache.<String, PdxInstance>getRegion(REGION).put("key", record("restored", 1, 0));
    awaitFlush();
    assertThat(vectorKeys()).containsExactly("key");
    assertThat(textKeys("restored")).containsExactly("key");
  }

  @Test
  public void vectorOnlyIndexPreservesVectorDefinitionAfterExportAndReload() throws Exception {
    service().createIndexFactory()
        .addVectorField("embedding", 2, VectorSimilarityFunction.COSINE)
        .create(INDEX, REGION);
    cache.createRegionFactory(RegionShortcut.PARTITION).create(REGION);
    assertThat(service().getIndex(INDEX, REGION).getVectorFields()).containsKey("embedding");

    byte[] xml = export();
    cache.close();
    openCache();
    cache.loadCacheXml(new ByteArrayInputStream(xml));

    LuceneIndex after = service().getIndex(INDEX, REGION);
    assertThat(after.getFieldNames()).isEmpty();
    assertThat(after.getVectorFields()).containsEntry("embedding",
        new VectorIndexMetadata("embedding", 2, VectorSimilarityFunction.COSINE));
    cache.<String, PdxInstance>getRegion(REGION).put("key", record("restored", 1, 0));
    awaitFlush();
    assertThat(vectorKeys()).containsExactly("key");
  }

  @Test
  public void clusterConfigurationModelPreservesVectorField() throws Exception {
    Index index = new Index();
    index.setName(INDEX);
    Index.VectorField field = new Index.VectorField();
    field.setName("embedding");
    field.setDimension(2);
    field.setSimilarity("COSINE");
    index.getVectorField().add(field);

    JAXBContext context = JAXBContext.newInstance(Index.class);
    StringWriter output = new StringWriter();
    context.createMarshaller().marshal(index, output);
    Index restored = (Index) context.createUnmarshaller()
        .unmarshal(new StringReader(output.toString()));

    assertThat(restored.getName()).isEqualTo(INDEX);
    assertThat(restored.getVectorField()).singleElement().satisfies(vector -> {
      assertThat(vector.getName()).isEqualTo("embedding");
      assertThat(vector.getDimension()).isEqualTo(2);
      assertThat(vector.getSimilarity()).isEqualTo("COSINE");
    });
  }

  @Test
  public void pdxReadFailureRemovesTheOldVectorAndIndexesTheNewText() throws Exception {
    Region<String, PdxInstance> region = createMixedIndex();
    region.put("key", record("original", 1, 0));
    awaitFlush();
    assertThat(vectorKeys()).containsExactly("key");

    PdxInstance damaged = cache.createPdxInstanceFactory("UnreadableEmbedding")
        .writeString("title", "updated").writeObject("embedding", new UnreadableValue()).create();
    assertThatThrownBy(() -> damaged.getField("embedding"))
        .isInstanceOf(PdxSerializationException.class);
    region.put("key", damaged);
    awaitFlush();
    assertThat(textKeys("updated")).containsExactly("key");
    assertThat(textKeys("original")).isEmpty();
    assertThat(vectorKeys()).isEmpty();
  }

  private static class UnreadableValue implements Serializable {
    private static final long serialVersionUID = 1L;

    private void readObject(ObjectInputStream in) throws InvalidObjectException {
      throw new InvalidObjectException("Unreadable embedding");
    }
  }

  @Test
  public void schemaAndClusterConfigurationPreserveInterleavedFields() throws Exception {
    String xml = cacheXml("<l:vector-field name='v' dimension='2'/>"
        + "<l:field name='title'/><l:vector-field name='w' dimension='3' similarity=' EUCLIDEAN '/>");
    Schema schema = schema();
    validate(schema, xml);
    JAXBService binding = JAXBService.createWithValidation(CacheConfig.class, Index.class);
    CacheConfig config = binding.unMarshall(xml);
    String persisted = binding.marshall(config);
    validate(schema, persisted);
    load(persisted);
    LuceneIndex index = service().getIndex(INDEX, REGION);
    assertThat(index.getFieldNames()).containsExactly("title");
    assertThat(index.getVectorFields()).containsOnlyKeys("v", "w")
        .containsEntry("v", new VectorIndexMetadata("v", 2, VectorSimilarityFunction.COSINE))
        .containsEntry("w", new VectorIndexMetadata("w", 3, VectorSimilarityFunction.EUCLIDEAN));
  }

  @Test
  public void schemaAndCacheXmlRejectInvalidVectorDeclarations() throws Exception {
    Schema schema = schema();
    for (String fields : new String[] {"", "<l:vector-field name='v' dimension='0'/>",
        "<l:vector-field name='v' dimension='1' similarity=' '/>",
        "<l:vector-field name='v' dimension='1' similarity='cosine'/>",
        "<l:vector-field name='v' dimension='1' similarity='UNKNOWN'/>"}) {
      String xml = cacheXml(fields);
      assertThatThrownBy(() -> validate(schema, xml)).isInstanceOf(SAXException.class);
      // Leave the extension schema out to exercise the SAX parser independently of XSD validation.
      String cacheSchemaOnly = xml.replace("http://geode.apache.org/schema/lucene "
          + "http://geode.apache.org/schema/lucene/lucene-1.0.xsd", "");
      assertThatThrownBy(() -> load(cacheSchemaOnly)).isInstanceOf(CacheXmlException.class);
    }
  }

  @Test
  public void duplicateXmlMustMatchAnInitializedOrDefinedVectorIndex() {
    String field = "<l:vector-field name='embedding' dimension='2'/>";
    service().createIndexFactory().addVectorField("embedding", 2, VectorSimilarityFunction.COSINE)
        .create(INDEX, REGION);
    assertThatThrownBy(() -> load(cacheXml("<l:field name='title'/>")))
        .hasStackTraceContaining("Cannot create Lucene index");
    load(cacheXml(field));
    load(cacheXml(field));
    assertThatThrownBy(() -> load(cacheXml(field.replace("'2'", "'3'"))))
        .hasStackTraceContaining("dimension");
    assertThat(service().getIndex(INDEX, REGION).getVectorFields().get("embedding").getDimension())
        .isEqualTo(2);
  }

  @Test
  public void lexicalOnlyDuplicatesRemainToleratedButAddingAVectorRequiresCompatibility() {
    service().createIndexFactory().addField("title").create(INDEX, REGION);
    load(cacheXml("<l:field name='different'/>"));
    assertThat(service().getIndex(INDEX, REGION).getFieldNames()).containsExactly("title");
    assertThatThrownBy(
        () -> load(cacheXml("<l:field name='title'/><l:vector-field name='v' dimension='2'/>")))
            .hasStackTraceContaining("vector fields");
  }

  private static String cacheXml(String fields) {
    return "<cache xmlns='http://geode.apache.org/schema/cache' "
        + "xmlns:l='http://geode.apache.org/schema/lucene' "
        + "xmlns:xsi='http://www.w3.org/2001/XMLSchema-instance' "
        + "xsi:schemaLocation='http://geode.apache.org/schema/cache "
        + "http://geode.apache.org/schema/cache/cache-1.0.xsd "
        + "http://geode.apache.org/schema/lucene http://geode.apache.org/schema/lucene/lucene-1.0.xsd' "
        + "version='1.0'>"
        + "<region name='" + REGION + "' refid='PARTITION'><l:index name='" + INDEX + "'>"
        + fields + "</l:index></region></cache>";
  }

  private void load(String xml) {
    cache.loadCacheXml(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
  }

  private static Schema schema() throws SAXException {
    String base = "/META-INF/schemas/geode.apache.org/schema/";
    URL cacheSchema =
        LuceneVectorIndexIntegrationTest.class.getResource(base + "cache/cache-1.0.xsd");
    URL luceneSchema =
        LuceneVectorIndexIntegrationTest.class.getResource(base + "lucene/lucene-1.0.xsd");
    SchemaFactory factory = SchemaFactory.newInstance(XMLConstants.W3C_XML_SCHEMA_NS_URI);
    factory.setProperty(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
    return factory.newSchema(new Source[] {new StreamSource(cacheSchema.toExternalForm()),
        new StreamSource(luceneSchema.toExternalForm())});
  }

  private static void validate(Schema schema, String xml) throws Exception {
    schema.newValidator().validate(new StreamSource(new StringReader(xml)));
  }

  private byte[] export() {
    ByteArrayOutputStream output = new ByteArrayOutputStream();
    PrintWriter writer = new PrintWriter(output);
    CacheXmlGenerator.generate(cache, writer, false, false);
    writer.flush();
    return output.toByteArray();
  }

  private Region<String, PdxInstance> createMixedIndex() {
    service().createIndexFactory().setFields("title")
        .addVectorField("embedding", 2, VectorSimilarityFunction.COSINE)
        .create(INDEX, REGION);
    return cache.<String, PdxInstance>createRegionFactory(RegionShortcut.PARTITION).create(REGION);
  }

  private PdxInstance record(String title, float... vector) {
    return cache.createPdxInstanceFactory("SearchDocument")
        .writeString("title", title)
        .writeFloatArray("embedding", vector)
        .create();
  }

  private void awaitFlush() throws InterruptedException {
    assertThat(service().waitUntilFlushed(INDEX, REGION, 15, TimeUnit.SECONDS)).isTrue();
  }

  private Collection<String> vectorKeys() throws LuceneQueryException {
    return service().createLuceneQueryFactory().setLimit(1)
        .<String, PdxInstance>create(INDEX, REGION,
            index -> new KnnFloatVectorQuery("embedding", new float[] {1, 0}, 1))
        .findKeys();
  }

  private Collection<String> textKeys(String token) throws LuceneQueryException {
    return service().createLuceneQueryFactory()
        .<String, PdxInstance>create(INDEX, REGION, token, "title")
        .findKeys();
  }

  private LuceneService service() {
    return LuceneServiceProvider.get(cache);
  }
}
