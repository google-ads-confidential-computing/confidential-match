/*
 * Copyright 2025 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cm.util;

import static com.google.cm.util.ProtoUtils.getJsonFromProto;
import static com.google.cm.util.ProtoUtils.getProtoFromJson;
import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.cm.mrp.api.ConfidentialMatchDataRecordProto.KeyValue;
import com.google.cm.mrp.api.EncryptionMetadataProto.EncryptionMetadata.WrappedKeyInfo;
import com.google.cm.shared.api.errors.ErrorResponseProto.Details;
import com.google.protobuf.Any;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Field;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.StringValue;
import com.google.protobuf.Type;
import java.util.Collections;
import java.util.Set;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class ProtoUtilsTest {

  @Test
  public void getJsonFromProto_returnsJson() throws Exception {
    String expected = "someKindOfString"; // this counts as a JSON version of StringValue
    StringValue proto = StringValue.newBuilder().setValue(expected).build();

    String json = getJsonFromProto(proto);

    assertThat(json).contains(expected);
  }

  @Test
  public void getJsonFromProto_withFieldsToAlwaysOutput_outputsSelectedTopLevelDefaultsOnly()
      throws Exception {
    Set<FieldDescriptor> fieldsToAlwaysOutput =
        Set.of(
            Type.getDescriptor().findFieldByNumber(Type.NAME_FIELD_NUMBER),
            Type.getDescriptor().findFieldByNumber(Type.FIELDS_FIELD_NUMBER),
            Field.getDescriptor().findFieldByNumber(Field.NUMBER_FIELD_NUMBER));
    Type proto = Type.getDefaultInstance();

    String json = getJsonFromProto(proto, fieldsToAlwaysOutput);

    assertThat(json).isEqualTo("{\"name\":\"\",\"fields\":[]}");
  }

  @Test
  public void getJsonFromProto_withFieldsToAlwaysOutput_outputsSelectedNestedDefaultsOnly()
      throws Exception {
    Set<FieldDescriptor> fieldsToAlwaysOutput =
        Set.of(
            Type.getDescriptor().findFieldByNumber(Type.NAME_FIELD_NUMBER),
            Type.getDescriptor().findFieldByNumber(Type.FIELDS_FIELD_NUMBER),
            Field.getDescriptor().findFieldByNumber(Field.NUMBER_FIELD_NUMBER));
    Type protoWithDefaultChild = Type.newBuilder().addFields(Field.getDefaultInstance()).build();

    String json = getJsonFromProto(protoWithDefaultChild, fieldsToAlwaysOutput);

    assertThat(json).isEqualTo("{\"name\":\"\",\"fields\":[{\"number\":0}]}");
  }

  @Test
  public void getJsonFromProto_withFieldsToAlwaysOutput_outputsPopulatedUnselectedFields()
      throws Exception {
    Set<FieldDescriptor> fieldsToAlwaysOutput =
        Set.of(
            Type.getDescriptor().findFieldByNumber(Type.NAME_FIELD_NUMBER),
            Type.getDescriptor().findFieldByNumber(Type.FIELDS_FIELD_NUMBER),
            Field.getDescriptor().findFieldByNumber(Field.NUMBER_FIELD_NUMBER));
    Type proto =
        Type.newBuilder()
            .addOneofs("my_oneof")
            .addFields(Field.newBuilder().setName("my_field"))
            .build();

    String json = getJsonFromProto(proto, fieldsToAlwaysOutput);

    assertThat(json)
        .isEqualTo(
            "{\"name\":\"\",\"fields\":[{\"number\":0,\"name\":\"my_field\"}],"
                + "\"oneofs\":[\"my_oneof\"]}");
  }

  @Test
  public void getJsonFromProto_withEmptyFieldsToAlwaysOutput_omitsAllDefaultFields()
      throws Exception {
    Type proto = Type.getDefaultInstance();
    Set<FieldDescriptor> emptyFields = Set.of();

    String json = getJsonFromProto(proto, emptyFields);

    assertThat(json).isEqualTo("{}");
  }

  @Test
  public void getJsonFromProto_mapFieldExcludedFromFieldsToAlwaysOutput_omitsEmptyMap()
      throws Exception {
    Details details = Details.getDefaultInstance();
    Set<FieldDescriptor> fieldsWithoutMap =
        Set.of(
            Details.getDescriptor().findFieldByNumber(Details.REASON_FIELD_NUMBER),
            Details.getDescriptor().findFieldByNumber(Details.DOMAIN_FIELD_NUMBER));

    String json = getJsonFromProto(details, fieldsWithoutMap);

    assertThat(json).isEqualTo("{\"reason\":\"\",\"domain\":\"\"}");
  }

  @Test
  public void getJsonFromProto_mapFieldIncludedInFieldsToAlwaysOutput_outputsEmptyMapObject()
      throws Exception {
    Details details = Details.getDefaultInstance();
    Set<FieldDescriptor> mapFieldOnly =
        Set.of(Details.getDescriptor().findFieldByNumber(Details.METADATA_FIELD_NUMBER));

    String json = getJsonFromProto(details, mapFieldOnly);

    assertThat(json).isEqualTo("{\"metadata\":{}}");
  }

  @Test
  public void getJsonFromProto_nullProto_throwsNullPointerException() {
    assertThrows(NullPointerException.class, () -> getJsonFromProto(null));
  }

  @Test
  public void getJsonFromProto_withFieldsToAlwaysOutputAndNullProto_throwsNullPointerException() {
    Set<FieldDescriptor> emptyFields = Set.of();

    assertThrows(NullPointerException.class, () -> getJsonFromProto(null, emptyFields));
  }

  @Test
  public void getJsonFromProto_nullFieldsToAlwaysOutput_throwsNullPointerException() {
    Type proto = Type.getDefaultInstance();

    assertThrows(NullPointerException.class, () -> getJsonFromProto(proto, null));
  }

  @Test
  public void getJsonFromProto_fieldsToAlwaysOutputContainingNull_throwsNullPointerException() {
    Type proto = Type.getDefaultInstance();
    Set<FieldDescriptor> fieldsWithNull = Collections.singleton(null);

    assertThrows(NullPointerException.class, () -> getJsonFromProto(proto, fieldsWithNull));
  }

  @Test
  public void
      getJsonFromProto_singularMessageFieldInFieldsToAlwaysOutput_throwsIllegalArgumentException() {
    Type proto = Type.getDefaultInstance();
    FieldDescriptor singularMessageField =
        Type.getDescriptor().findFieldByNumber(Type.SOURCE_CONTEXT_FIELD_NUMBER);
    Set<FieldDescriptor> fieldsToAlwaysOutput = Set.of(singularMessageField);

    var thrown =
        assertThrows(
            IllegalArgumentException.class, () -> getJsonFromProto(proto, fieldsToAlwaysOutput));

    assertThat(thrown).hasMessageThat().contains(singularMessageField.getFullName());
  }

  @Test
  public void getJsonFromProto_oneofFieldInFieldsToAlwaysOutput_throwsIllegalArgumentException() {
    KeyValue proto = KeyValue.getDefaultInstance();
    FieldDescriptor oneofField =
        KeyValue.getDescriptor().findFieldByNumber(KeyValue.STRING_VALUE_FIELD_NUMBER);
    Set<FieldDescriptor> fieldsToAlwaysOutput = Set.of(oneofField);

    var thrown =
        assertThrows(
            IllegalArgumentException.class, () -> getJsonFromProto(proto, fieldsToAlwaysOutput));

    assertThat(thrown).hasMessageThat().contains(oneofField.getFullName());
  }

  @Test
  public void
      getJsonFromProto_proto3OptionalFieldInFieldsToAlwaysOutput_throwsIllegalArgumentException() {
    WrappedKeyInfo proto = WrappedKeyInfo.getDefaultInstance();
    FieldDescriptor proto3OptionalField =
        WrappedKeyInfo.getDescriptor()
            .findFieldByNumber(WrappedKeyInfo.KMS_WIP_PROVIDER_FIELD_NUMBER);
    Set<FieldDescriptor> fieldsToAlwaysOutput = Set.of(proto3OptionalField);

    var thrown =
        assertThrows(
            IllegalArgumentException.class, () -> getJsonFromProto(proto, fieldsToAlwaysOutput));

    assertThat(thrown).hasMessageThat().contains(proto3OptionalField.getFullName());
  }

  @Test
  public void getJsonFromProto_invalidProto_throwsException() {
    String expected = "someKindOfTypeUrl";
    Any proto = Any.newBuilder().setTypeUrl(expected).build();

    var ex = assertThrows(InvalidProtocolBufferException.class, () -> getJsonFromProto(proto));

    assertThat(ex).hasMessageThat().isEqualTo("Invalid type url found: " + expected);
  }

  @Test
  public void getProtoFromJson_returnsProto() throws Exception {
    String expected = "someKindOfString"; // this counts as a JSON version of StringValue

    var proto = getProtoFromJson(expected, StringValue.class);

    assertThat(proto.getValue()).isEqualTo(expected);
  }

  @Test
  public void getProtoFromJson_invalidJson_throwsException() {
    String json = "not-json";

    var ex =
        assertThrows(InvalidProtocolBufferException.class, () -> getProtoFromJson(json, Any.class));

    assertThat(ex).hasMessageThat().isEqualTo("Expect message object but got: \"" + json + "\"");
  }

  @Test
  public void getProtoFromJson_newBuilderNotImplemented_throwsException() {
    String json = "ignored";

    var ex =
        assertThrows(
            InvalidProtocolBufferException.class, () -> getProtoFromJson(json, Message.class));

    assertThat(ex)
        .hasMessageThat()
        .isEqualTo("Message type 'M' does not implement method 'M.Builder newBuilder()'.");
    assertThat(ex).hasCauseThat().isInstanceOf(java.io.IOException.class);
    assertThat(ex)
        .hasCauseThat()
        .hasCauseThat()
        .isInstanceOf(java.lang.ReflectiveOperationException.class);
  }
}
