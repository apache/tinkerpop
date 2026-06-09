# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

@StepClassFilter @StepHasNot
Feature: Step - hasNot()

  @TinyGremlin
  Scenario: g_V_hasNotXageX_name
    Given the modern graph
    And the intent
      """
      What are the names of vertices that do not have an age?
      """
    And the traversal of
    """
    g.V().hasNot("age").values("name")
    """
    When iterated to list
    Then the result should be unordered
      | result |
      | lop |
      | ripple |

  @TinyGremlin
  Scenario: g_V_hasNotXlangX_name
    Given the modern graph
    And the traversal of
      """
      g.V().hasNot("lang").values("name")
      """
    When iterated to list
    Then the result should be unordered
      | result |
      | marko  |
      | vadas  |
      | josh   |
      | peter  |

  Scenario: g_V_hasLabelXpersonX_hasNotXageX_name
    Given the modern graph
    And the intent
      """
      What are the names of people who do not have an age?
      """
    And the traversal of
      """
      g.V().hasLabel("person").hasNot("age").values("name")
      """
    When iterated to list
    Then the result should be empty