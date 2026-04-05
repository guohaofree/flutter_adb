// Copyright 2024 Pepe Tiebosch (byme.dev). All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file.

library;

import 'dart:convert';
import 'dart:typed_data';

import 'package:flutter_adb/adb_connection.dart';
import 'package:flutter_adb/adb_crypto.dart';
import 'package:flutter_adb/adb_protocol.dart';
import 'package:flutter_adb/adb_stream.dart';

export 'package:flutter_adb/adb_connection.dart';
export 'package:flutter_adb/adb_crypto.dart';
export 'package:flutter_adb/adb_pairing.dart';
export 'package:flutter_adb/adb_stream.dart';

class Adb {
  /// Convenience method to open an ADB connection, open a shell and send a single command, then closing the connection.
  /// The function will return the sanitized output of the command.
  static Future<String> sendSingleCommand(
    String command, {
    String ip = '127.0.0.1',
    int port = 5555,
    AdbCrypto? crypto,
  }) async {
    AdbConnection connection = AdbConnection(ip, port, crypto ?? AdbCrypto());
    if (!await connection.connect()) {
      print('Failed to connect to $ip:$port');
      return '';
    }
    String finalCommand = '$command;exit\n';
    AdbStream stream = await connection.openShell();
    await stream.writeString(finalCommand);
    String output = await stream.onPayload
        .fold('', (previous, element) => previous + utf8.decode(element))
        .timeout(
      const Duration(minutes: 1),
      onTimeout: () {
        print('Timeout closing the stream.');
        stream.close();
        return '';
      },
    );
    await connection.disconnect();
    // Sanitize output
    output = output.replaceAll('\r', '');
    output.endsWith('\n')
        ? output = output.substring(0, output.length - 1)
        : output;
    return output.split(finalCommand).last.trim();
  }

  static Future<void> pushFileData(
    Uint8List fileData,
    String remotePath,
    String fileMode, // eg '0644',
    String ip,
    int port,
    AdbCrypto? crypto,
  ) async {
    AdbConnection connection = AdbConnection(ip, port, crypto ?? AdbCrypto());
    if (!await connection.connect()) {
      print('Failed to connect to $ip:$port');
      return;
    }
    AdbStream stream = await connection.openSync();

    String remotePathMode = '$remotePath,$fileMode';
    int sendLen = remotePathMode.length;
    final sendCommandBytes = BytesBuilder();
    sendCommandBytes.add(utf8.encode('SEND'));
    sendCommandBytes.add(AdbCrypto.intToBytes32EndianLittle(sendLen));
    sendCommandBytes.add(utf8.encode(remotePathMode));
    await stream.write(sendCommandBytes.toBytes(), true);
    await stream.writeData(fileData);
    final doneBytes = BytesBuilder();
    doneBytes.add(utf8.encode('DONE'));
    int timestamp = DateTime.now().millisecondsSinceEpoch ~/ 1000;
    doneBytes.add(AdbCrypto.intToBytes32EndianLittle(timestamp));
    await stream.write(doneBytes.toBytes(), true);

    await connection.disconnect();
  }
}
