 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

Google Cloud Video Intelligence Operators
=========================================

.. _video-intelligence-deprecation-warning:

.. warning::
    The Google Cloud Video Intelligence API is deprecated since September 14, 2026 and will be shut down on
    September 14, 2027. The Cloud Video Intelligence operators and hook are deprecated and will be removed
    after June 30, 2027. Google recommends migrating to the
    `Gemini family of models <https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/google-models>`__
    using :doc:`/operators/cloud/gen_ai` (for example,
    :class:`~airflow.providers.google.cloud.operators.gen_ai.GenAIGenerateContentOperator`).

Prerequisite Tasks
------------------

.. include:: /operators/_partials/prerequisite_tasks.rst

.. _howto/operator:CloudVideoIntelligenceDetectVideoLabelsOperator:

CloudVideoIntelligenceDetectVideoLabelsOperator
-----------------------------------------------

.. warning::
    This operator is deprecated and will be removed after June 30, 2027. Please use
    :class:`~airflow.providers.google.cloud.operators.gen_ai.GenAIGenerateContentOperator` instead.
    For more information, see the :ref:`deprecation notice <video-intelligence-deprecation-warning>`.

Performs video annotation, annotating video labels.

For parameter definition, take a look at
:class:`~airflow.providers.google.cloud.operators.video_intelligence.CloudVideoIntelligenceDetectVideoLabelsOperator`

Templating
""""""""""

.. literalinclude:: /../../google/src/airflow/providers/google/cloud/operators/video_intelligence.py
    :language: python
    :dedent: 4
    :start-after: [START gcp_video_intelligence_detect_labels_template_fields]
    :end-before: [END gcp_video_intelligence_detect_labels_template_fields]

More information
""""""""""""""""

Note: The duration of video annotation operation is equal or longer than the annotation video itself.

.. _howto/operator:CloudVideoIntelligenceDetectVideoExplicitContentOperator:

CloudVideoIntelligenceDetectVideoExplicitContentOperator
--------------------------------------------------------

.. warning::
    This operator is deprecated and will be removed after June 30, 2027. Please use
    :class:`~airflow.providers.google.cloud.operators.gen_ai.GenAIGenerateContentOperator` instead.
    For more information, see the :ref:`deprecation notice <video-intelligence-deprecation-warning>`.

Performs video annotation, annotating explicit content.

For parameter definition, take a look at
:class:`~airflow.providers.google.cloud.operators.video_intelligence.CloudVideoIntelligenceDetectVideoExplicitContentOperator`

Templating
""""""""""

.. literalinclude:: /../../google/src/airflow/providers/google/cloud/operators/video_intelligence.py
    :language: python
    :dedent: 4
    :start-after: [START gcp_video_intelligence_detect_explicit_content_template_fields]
    :end-before: [END gcp_video_intelligence_detect_explicit_content_template_fields]

More information
""""""""""""""""

Note: The duration of video annotation operation is equal or longer than the annotation video itself.

.. _howto/operator:CloudVideoIntelligenceDetectVideoShotsOperator:

CloudVideoIntelligenceDetectVideoShotsOperator
----------------------------------------------

.. warning::
    This operator is deprecated and will be removed after June 30, 2027. Please use
    :class:`~airflow.providers.google.cloud.operators.gen_ai.GenAIGenerateContentOperator` instead.
    For more information, see the :ref:`deprecation notice <video-intelligence-deprecation-warning>`.

Performs video annotation, annotating video shots.

For parameter definition, take a look at
:class:`~airflow.providers.google.cloud.operators.video_intelligence.CloudVideoIntelligenceDetectVideoShotsOperator`

Templating
""""""""""

.. literalinclude:: /../../google/src/airflow/providers/google/cloud/operators/video_intelligence.py
    :language: python
    :dedent: 4
    :start-after: [START gcp_video_intelligence_detect_video_shots_template_fields]
    :end-before: [END gcp_video_intelligence_detect_video_shots_template_fields]

More information
""""""""""""""""

Note: The duration of video annotation operation is equal or longer than the annotation video itself.

Reference
---------

For further information, look at:

* `Client Library Documentation <https://cloud.google.com/python/docs/reference/videointelligence/latest>`__
* `Product Documentation <https://cloud.google.com/video-intelligence/docs/>`__
* `Video Intelligence API Deprecations <https://cloud.google.com/video-intelligence/docs/deprecations>`__
