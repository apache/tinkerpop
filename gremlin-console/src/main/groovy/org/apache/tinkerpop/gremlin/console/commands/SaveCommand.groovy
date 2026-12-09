/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.tinkerpop.gremlin.console.commands

import org.apache.groovy.groovysh.jline.GroovyCommands
import org.apache.groovy.groovysh.jline.GroovyEngine
import org.jline.builtins.Completers
import org.jline.reader.Completer

import java.nio.file.Path
import java.nio.file.Paths

/**
 * Takes the place of groovysh's {@code /save}, which saves the session's variables as JSON when no file is given. That
 * fails on Gremlin objects such as a {@code GraphTraversalSource}, so the console requires a file name.
 */
class SaveCommand extends GremlinCommand {

    private final GroovyEngine engine

    SaveCommand(final GroovyEngine engine) {
        super("/save")
        this.engine = engine
    }

    @Override
    String description() { "Save the buffer to a file" }

    @Override
    String usage() { "[-o|--overwrite] <file>" }

    @Override
    String help() { "Save the buffer to a file. An existing file is replaced only with -o or --overwrite." }

    @Override
    List<Completer> completers() {
        return [COMMAND_WORD, new Completers.FilesCompleter({ currentDir() } as java.util.function.Supplier<Path>)]
    }

    @Override
    Object execute(final List<String> arguments) {
        final boolean overwrite = !arguments.isEmpty() && (arguments[0] == "-o" || arguments[0] == "--overwrite")
        final List<String> files = overwrite ? arguments.drop(1) : arguments
        if (files.size() != 1) fail("Command ':save' requires arguments: ${usage()}")
        GroovyCommands.saveFile(engine, currentDir().resolve(files[0]).toFile(), overwrite)
        return null
    }

    /**
     * The directory groovysh resolves file names against, which it keeps in {@code PWD} and {@code /cd} changes.
     * Scripts run with -i or -e before groovysh starts and sets {@code PWD}, so they use the working directory, as does
     * a session where {@code PWD} was deleted or assigned something other than a path.
     */
    private Path currentDir() {
        final Object pwd = engine.hasVariable("PWD") ? engine.get("PWD") : null
        return pwd instanceof Path ? (Path) pwd : Paths.get(System.getProperty("user.dir"))
    }
}
