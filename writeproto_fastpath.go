/*
 *
 * Copyright 2026 gRPC authors.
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
 *
 */

package grpc

import (
	"reflect"

	"google.golang.org/grpc/internal/transport"
)

// WriteProto (INLINE_TX: marshal a proto message directly into the transport's
// send buffer) is an OPTIONAL, non-portable fast path. It is deliberately NOT
// part of the byte-based pluggable transport interface
// (transport.ClientStreamIface / ServerStreamIface), because "marshal an
// application message" is a codec responsibility that is not portable across
// gRPC languages. Core therefore detects it by assertion and uses it only when
// the transport stream offers it: both the first-party monolithic transport and
// a plugin that forwards the optional ProtoWriteStream capability keep
// INLINE_TX, while a stream that implements only the
// mandatory byte interface transparently falls back to the standard Write path.

// writeProtoCapable is the optional INLINE_TX capability. The client and server
// concrete streams share the identical signature, so one interface covers both.
// CanWriteProto reports whether WriteProto can ever handle a message on this
// stream: the built-in HTTP/2 streams carry the method (they share the
// concrete stream type with the in-tree SHM transport) but report false, so
// core skips INLINE_TX for them entirely.
type writeProtoCapable interface {
	WriteProto(msg any, opts *transport.WriteOptions) (bool, error)
	CanWriteProto() bool
}

// streamCanWriteProto reports whether the transport stream s offers INLINE_TX.
// Core records it once per stream and skips the INLINE_TX path (proto.Size,
// the WriteProto attempt) on streams that do not.
func streamCanWriteProto(s any) bool {
	wp, ok := s.(writeProtoCapable)
	return ok && wp.CanWriteProto()
}

// builtinProtoCodecPkg is the package of grpc-go's built-in proto codec.
const builtinProtoCodecPkg = "google.golang.org/grpc/encoding/proto"

// isBuiltinProtoCodec reports whether c is grpc-go's built-in proto codec, the
// only codec whose wire bytes INLINE_TX reproduces (WriteProto marshals with
// protobuf directly and bypasses the codec). A user codec registered under the
// name "proto" keeps its own marshal semantics on the standard path. Only
// evaluated on streams that offer INLINE_TX.
func isBuiltinProtoCodec(c baseCodec) bool {
	t := reflect.TypeOf(c)
	if t == nil {
		return false
	}
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t.PkgPath() == builtinProtoCodecPkg
}

// tryClientWriteProto invokes the optional INLINE_TX fast path when available.
// It returns (false, nil) when the stream does not implement it, signalling the
// caller to use the standard Write path.
func tryClientWriteProto(s transport.ClientStreamIface, msg any, opts *transport.WriteOptions) (handled bool, err error) {
	if wp, ok := s.(writeProtoCapable); ok {
		return wp.WriteProto(msg, opts)
	}
	return false, nil
}

// tryServerWriteProto is the server-side analogue of tryClientWriteProto.
func tryServerWriteProto(s transport.ServerStreamIface, msg any, opts *transport.WriteOptions) (handled bool, err error) {
	if wp, ok := s.(writeProtoCapable); ok {
		return wp.WriteProto(msg, opts)
	}
	return false, nil
}
