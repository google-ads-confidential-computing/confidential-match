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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;

import com.google.common.collect.ImmutableSet;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor.JavaType;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.MessageOrBuilder;
import com.google.protobuf.util.JsonFormat;
import java.io.IOException;
import java.util.Set;

/** Parsing utility for protocol buffers. */
public final class ProtoUtils {

  private ProtoUtils() {}

  /** Prints a protocol buffer into a JSON string. */
  public static String getJsonFromProto(MessageOrBuilder proto)
      throws InvalidProtocolBufferException {
    checkNotNull(proto, "proto must not be null");
    return JsonFormat.printer()
        .alwaysPrintFieldsWithNoPresence()
        .omittingInsignificantWhitespace()
        .print(proto);
  }

  /**
   * Prints a protocol buffer into a JSON string, always outputting default values for the specified
   * fields.
   *
   * <p>Note that {@link JsonFormat.Printer#includingDefaultValueFields(Set)} does not honor
   * singular message fields or oneof fields (including proto3 {@code optional} fields backed by a
   * synthetic oneof), so passing such fields is rejected with {@link IllegalArgumentException}.
   * Repeated message fields and map fields are supported.
   *
   * @param proto the protocol buffer message or builder to serialize
   * @param fieldsToAlwaysOutput field descriptors whose default values should always be printed
   * @return compact JSON representation of {@code proto}
   * @throws NullPointerException if {@code proto}, {@code fieldsToAlwaysOutput}, or any element of
   *     {@code fieldsToAlwaysOutput} is {@code null}
   * @throws IllegalArgumentException if {@code fieldsToAlwaysOutput} contains a singular message
   *     field or a oneof field (including proto3 {@code optional} fields)
   * @throws InvalidProtocolBufferException if {@code proto} contains an {@code Any} type that
   *     cannot be resolved
   */
  public static String getJsonFromProto(
      MessageOrBuilder proto, Set<FieldDescriptor> fieldsToAlwaysOutput)
      throws InvalidProtocolBufferException {
    checkNotNull(proto, "proto must not be null");
    checkNotNull(fieldsToAlwaysOutput, "fieldsToAlwaysOutput must not be null");
    ImmutableSet<FieldDescriptor> validatedFields = ImmutableSet.copyOf(fieldsToAlwaysOutput);
    for (FieldDescriptor field : validatedFields) {
      checkArgument(
          !(field.getJavaType() == JavaType.MESSAGE && !field.isRepeated()),
          "JsonFormat.Printer.includingDefaultValueFields ignores singular message fields, got:"
              + " %s",
          field.getFullName());
      checkArgument(
          field.getContainingOneof() == null,
          "JsonFormat.Printer.includingDefaultValueFields ignores oneof and proto3 optional"
              + " fields, got: %s",
          field.getFullName());
    }
    JsonFormat.Printer printer = JsonFormat.printer().omittingInsignificantWhitespace();
    if (!validatedFields.isEmpty()) {
      printer = printer.includingDefaultValueFields(validatedFields);
    }
    return printer.print(proto);
  }

  /** Converts a JSON string into the given protocol buffer. */
  public static <M extends Message> M getProtoFromJson(String json, Class<M> messageType)
      throws InvalidProtocolBufferException {
    Message.Builder builder;
    try {
      builder = (Message.Builder) messageType.getMethod("newBuilder").invoke(null);
    } catch (ReflectiveOperationException ex) {
      var cause = new IOException(ex);
      throw new InvalidProtocolBufferException(
          "Message type 'M' does not implement method 'M.Builder newBuilder()'.", cause);
    }

    JsonFormat.parser().ignoringUnknownFields().merge(json, builder);
    return messageType.cast(builder.build());
  }
}
