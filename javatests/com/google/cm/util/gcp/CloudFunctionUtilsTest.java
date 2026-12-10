/*
 * Copyright 2026 Google LLC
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

package com.google.cm.util.gcp;

import static com.google.cm.util.gcp.CloudFunctionUtils.loadHttpResponseFromProto;
import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.google.cloud.functions.HttpResponse;
import com.google.cm.shared.api.errors.ErrorResponseProto.Details;
import com.google.cm.shared.api.errors.ErrorResponseProto.ErrorResponse;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.protobuf.Any;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Type;
import java.io.BufferedWriter;
import java.io.StringWriter;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnit;
import org.mockito.junit.MockitoRule;

@RunWith(JUnit4.class)
public final class CloudFunctionUtilsTest {

  private static final ImmutableMap<String, String> DEFAULT_HEADERS =
      ImmutableMap.of("content-type", "application/json", "x-custom-header", "custom-value");

  private static final ImmutableSet<FieldDescriptor> SELECTED_ERROR_FIELDS =
      ImmutableSet.of(
          ErrorResponse.getDescriptor().findFieldByNumber(ErrorResponse.CODE_FIELD_NUMBER),
          ErrorResponse.getDescriptor().findFieldByNumber(ErrorResponse.MESSAGE_FIELD_NUMBER),
          ErrorResponse.getDescriptor().findFieldByNumber(ErrorResponse.DETAILS_FIELD_NUMBER),
          Details.getDescriptor().findFieldByNumber(Details.REASON_FIELD_NUMBER),
          Details.getDescriptor().findFieldByNumber(Details.DOMAIN_FIELD_NUMBER));

  @Rule public final MockitoRule mockito = MockitoJUnit.rule();

  @Mock private HttpResponse httpResponse;
  @Mock private BufferedWriter mockWriter;

  @Test
  public void loadHttpResponseFromProto_outputsAllDefaultFieldsAndSetsStatusAndHeaders()
      throws Exception {
    ErrorResponse responseProto =
        ErrorResponse.newBuilder().addDetails(Details.getDefaultInstance()).build();
    StringWriter stringWriter = new StringWriter();
    BufferedWriter bufferedWriter = new BufferedWriter(stringWriter);
    when(httpResponse.getWriter()).thenReturn(bufferedWriter);

    loadHttpResponseFromProto(httpResponse, responseProto, 200, DEFAULT_HEADERS);
    bufferedWriter.flush();
    String json = stringWriter.toString();

    assertThat(json)
        .isEqualTo(
            "{\"code\":0,\"message\":\"\",\"details\":["
                + "{\"reason\":\"\",\"domain\":\"\",\"metadata\":{}}]}");
    verify(httpResponse).setStatusCode(200);
    verify(httpResponse).appendHeader("content-type", "application/json");
    verify(httpResponse).appendHeader("x-custom-header", "custom-value");
  }

  @Test
  public void
      loadHttpResponseFromProto_withFieldsToAlwaysOutput_outputsSpecifiedDefaultsAndOmitsOthers()
          throws Exception {
    ErrorResponse responseProto =
        ErrorResponse.newBuilder().addDetails(Details.getDefaultInstance()).build();
    StringWriter stringWriter = new StringWriter();
    BufferedWriter bufferedWriter = new BufferedWriter(stringWriter);
    when(httpResponse.getWriter()).thenReturn(bufferedWriter);

    loadHttpResponseFromProto(
        httpResponse, responseProto, 200, DEFAULT_HEADERS, SELECTED_ERROR_FIELDS);
    bufferedWriter.flush();
    String json = stringWriter.toString();

    assertThat(json)
        .isEqualTo("{\"code\":0,\"message\":\"\",\"details\":[{\"reason\":\"\",\"domain\":\"\"}]}");
    verify(httpResponse).setStatusCode(200);
    verify(httpResponse).appendHeader("content-type", "application/json");
    verify(httpResponse).appendHeader("x-custom-header", "custom-value");
  }

  @Test
  public void loadHttpResponseFromProto_withEmptyFieldsToAlwaysOutput_omitsAllDefaultFields()
      throws Exception {
    ErrorResponse responseProto = ErrorResponse.getDefaultInstance();
    StringWriter stringWriter = new StringWriter();
    BufferedWriter bufferedWriter = new BufferedWriter(stringWriter);
    when(httpResponse.getWriter()).thenReturn(bufferedWriter);

    loadHttpResponseFromProto(httpResponse, responseProto, 204, DEFAULT_HEADERS, ImmutableSet.of());
    bufferedWriter.flush();
    String json = stringWriter.toString();

    assertThat(json).isEqualTo("{}");
    verify(httpResponse).setStatusCode(204);
    verify(httpResponse).appendHeader("content-type", "application/json");
    verify(httpResponse).appendHeader("x-custom-header", "custom-value");
  }

  @Test
  public void loadHttpResponseFromProto_setsStatusAndHeadersBeforeWritingBody() throws Exception {
    ErrorResponse responseProto = ErrorResponse.getDefaultInstance();
    when(httpResponse.getWriter()).thenReturn(mockWriter);

    loadHttpResponseFromProto(httpResponse, responseProto, 200, DEFAULT_HEADERS);

    InOrder inOrder = inOrder(httpResponse, mockWriter);
    inOrder.verify(httpResponse).setStatusCode(200);
    inOrder.verify(httpResponse).appendHeader("content-type", "application/json");
    inOrder.verify(httpResponse).appendHeader("x-custom-header", "custom-value");
    inOrder.verify(httpResponse).getWriter();
    inOrder.verify(mockWriter).write("{\"code\":0,\"message\":\"\",\"details\":[]}");
    inOrder.verifyNoMoreInteractions();
  }

  @Test
  public void
      loadHttpResponseFromProto_withFieldsToAlwaysOutput_setsStatusAndHeadersBeforeWritingBody()
          throws Exception {
    ErrorResponse responseProto = ErrorResponse.newBuilder().setMessage("bad request").build();
    when(httpResponse.getWriter()).thenReturn(mockWriter);

    loadHttpResponseFromProto(httpResponse, responseProto, 201, DEFAULT_HEADERS, ImmutableSet.of());

    InOrder inOrder = inOrder(httpResponse, mockWriter);
    inOrder.verify(httpResponse).setStatusCode(201);
    inOrder.verify(httpResponse).appendHeader("content-type", "application/json");
    inOrder.verify(httpResponse).appendHeader("x-custom-header", "custom-value");
    inOrder.verify(httpResponse).getWriter();
    inOrder.verify(mockWriter).write("{\"message\":\"bad request\"}");
    inOrder.verifyNoMoreInteractions();
  }

  @Test
  public void loadHttpResponseFromProto_nullHttpResponse_throwsNullPointerException() {
    ErrorResponse responseProto = ErrorResponse.getDefaultInstance();

    assertThrows(
        NullPointerException.class,
        () -> loadHttpResponseFromProto(null, responseProto, 200, DEFAULT_HEADERS));
  }

  @Test
  public void loadHttpResponseFromProto_withFieldsSetAndNullResponse_throwsNullPointerException() {
    ErrorResponse responseProto = ErrorResponse.getDefaultInstance();
    ImmutableSet<FieldDescriptor> emptyFields = ImmutableSet.of();

    assertThrows(
        NullPointerException.class,
        () -> loadHttpResponseFromProto(null, responseProto, 200, DEFAULT_HEADERS, emptyFields));
  }

  @Test
  public void loadHttpResponseFromProto_nullResponseProto_doesNotMutateHttpResponse() {
    assertThrows(
        NullPointerException.class,
        () -> loadHttpResponseFromProto(httpResponse, null, 200, DEFAULT_HEADERS));

    verifyNoInteractions(httpResponse);
  }

  @Test
  public void loadHttpResponseFromProto_withFieldsSetAndNullProto_doesNotMutateHttpResponse() {
    ImmutableSet<FieldDescriptor> emptyFields = ImmutableSet.of();

    assertThrows(
        NullPointerException.class,
        () -> loadHttpResponseFromProto(httpResponse, null, 200, DEFAULT_HEADERS, emptyFields));

    verifyNoInteractions(httpResponse);
  }

  @Test
  public void loadHttpResponseFromProto_nullHeaders_doesNotMutateHttpResponse() {
    ErrorResponse responseProto = ErrorResponse.getDefaultInstance();

    assertThrows(
        NullPointerException.class,
        () -> loadHttpResponseFromProto(httpResponse, responseProto, 200, null));

    verifyNoInteractions(httpResponse);
  }

  @Test
  public void loadHttpResponseFromProto_withFieldsSetAndNullHeaders_doesNotMutateHttpResponse() {
    ErrorResponse responseProto = ErrorResponse.getDefaultInstance();
    ImmutableSet<FieldDescriptor> emptyFields = ImmutableSet.of();

    assertThrows(
        NullPointerException.class,
        () -> loadHttpResponseFromProto(httpResponse, responseProto, 200, null, emptyFields));

    verifyNoInteractions(httpResponse);
  }

  @Test
  public void loadHttpResponseFromProto_nullFieldsToAlwaysOutput_doesNotMutateHttpResponse() {
    ErrorResponse responseProto = ErrorResponse.getDefaultInstance();
    Map<String, String> emptyHeaders = Map.of();

    assertThrows(
        NullPointerException.class,
        () -> loadHttpResponseFromProto(httpResponse, responseProto, 200, emptyHeaders, null));

    verifyNoInteractions(httpResponse);
  }

  @Test
  public void
      loadHttpResponseFromProto_nullElementInFieldsToAlwaysOutput_doesNotMutateHttpResponse() {
    ErrorResponse responseProto = ErrorResponse.getDefaultInstance();
    Map<String, String> emptyHeaders = Map.of();
    Set<FieldDescriptor> fieldsWithNull = Collections.singleton(null);

    assertThrows(
        NullPointerException.class,
        () ->
            loadHttpResponseFromProto(
                httpResponse, responseProto, 200, emptyHeaders, fieldsWithNull));

    verifyNoInteractions(httpResponse);
  }

  @Test
  public void loadHttpResponseFromProto_singularMessageFieldInSet_doesNotMutateHttpResponse() {
    ErrorResponse responseProto = ErrorResponse.getDefaultInstance();
    Map<String, String> emptyHeaders = Map.of();
    FieldDescriptor singularMessageField =
        Type.getDescriptor().findFieldByNumber(Type.SOURCE_CONTEXT_FIELD_NUMBER);
    ImmutableSet<FieldDescriptor> invalidFields = ImmutableSet.of(singularMessageField);

    assertThrows(
        IllegalArgumentException.class,
        () ->
            loadHttpResponseFromProto(
                httpResponse, responseProto, 200, emptyHeaders, invalidFields));

    verifyNoInteractions(httpResponse);
  }

  @Test
  public void loadHttpResponseFromProto_invalidProto_doesNotMutateHttpResponse() {
    Any invalidAny = Any.newBuilder().setTypeUrl("invalidTypeUrl").build();

    assertThrows(
        InvalidProtocolBufferException.class,
        () -> loadHttpResponseFromProto(httpResponse, invalidAny, 200, DEFAULT_HEADERS));

    verifyNoInteractions(httpResponse);
  }

  @Test
  public void loadHttpResponseFromProto_withFieldsSetAndInvalidProto_doesNotMutateHttpResponse() {
    Any invalidAny = Any.newBuilder().setTypeUrl("invalidTypeUrl").build();
    ImmutableSet<FieldDescriptor> emptyFields = ImmutableSet.of();

    assertThrows(
        InvalidProtocolBufferException.class,
        () ->
            loadHttpResponseFromProto(httpResponse, invalidAny, 200, DEFAULT_HEADERS, emptyFields));

    verifyNoInteractions(httpResponse);
  }
}
