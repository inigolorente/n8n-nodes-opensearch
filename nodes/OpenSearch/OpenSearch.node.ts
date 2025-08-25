/* eslint-disable n8n-nodes-base/node-filename-against-convention */
import type {
	IExecuteFunctions,
	IDataObject,
	INodeExecutionData,
	INodeType,
	INodeTypeDescription,
	JsonObject,
} from 'n8n-workflow';
import { jsonParse, NodeApiError, NodeConnectionType } from 'n8n-workflow';

import omit from 'lodash/omit';
import {
	openSearchBulkApiRequest,
	executeDocumentSearch,
	applySimpleMapping,
	buildDocumentBody,
	handleBulkOperation,
	executeDocumentOperation,
	executeIndexOperation,
} from './GenericFunctions';

import { documentFields, documentOperations, indexFields, indexOperations } from './descriptions';

import type { DocumentGetAllOptions, DocumentSearchOptions } from './types';

export class OpenSearch implements INodeType {
	description: INodeTypeDescription = {
		displayName: 'OpenSearch',
		name: 'opensearch',
		icon: 'file:opensearch.svg',
		group: ['transform'],
		version: 1,
		subtitle: '={{$parameter["operation"] + ": " + $parameter["resource"]}}',
		description: 'Consume the OpenSearch API',
		defaults: {
			name: 'OpenSearch',
		},
		// eslint-disable-next-line n8n-nodes-base/node-class-description-inputs-wrong-regular-node
		inputs: [NodeConnectionType.Main],
		// eslint-disable-next-line n8n-nodes-base/node-class-description-outputs-wrong
		outputs: [NodeConnectionType.Main],
		credentials: [
			{
				name: 'openSearchApi',
				required: true,
			},
		],
		properties: [
			{
				displayName: 'Resource',
				name: 'resource',
				type: 'options',
				noDataExpression: true,
				options: [
					{
						name: 'Document',
						value: 'document',
					},
					{
						name: 'Index',
						value: 'index',
					},
				],
				default: 'document',
			},
			...documentOperations,
			...documentFields,
			...indexOperations,
			...indexFields,
		],
	};

	async execute(this: IExecuteFunctions): Promise<INodeExecutionData[][]> {
		const items = this.getInputData();
		const returnData: INodeExecutionData[] = [];

		const resource = this.getNodeParameter('resource', 0) as 'document' | 'index';
		const operation = this.getNodeParameter('operation', 0);

		// biome-ignore lint/suspicious/noExplicitAny: <explanation>
		let responseData: any;

		let bulkBody: IDataObject = {};

		for (let i = 0; i < items.length; i++) {
			const bulkOperation = this.getNodeParameter('options.bulkOperation', i, false);
			if (resource === 'document') {
				// **********************************************************************
				//                                document
				// **********************************************************************
				if (operation === 'delete') {
					// ----------------------------------------
					//             document: delete
					// ----------------------------------------

					const indexId = this.getNodeParameter('indexId', i);
					const documentId = this.getNodeParameter('documentId', i);

					if (bulkOperation) {
						handleBulkOperation(bulkBody, i, 'delete', indexId as string, documentId as string);
					} else {
						responseData = await executeDocumentOperation.call(this, 'DELETE', indexId as string, documentId as string);
					}
				} else if (operation === 'get') {
					// ----------------------------------------
					//              document: get
					// ----------------------------------------

					const indexId = this.getNodeParameter('indexId', i);
					const documentId = this.getNodeParameter('documentId', i);
					const options = this.getNodeParameter('options', i);
					const simple = this.getNodeParameter('simple', i) as boolean;

					const qs = {} as IDataObject;
					if (Object.keys(options).length) {
						Object.assign(qs, options);
						qs._source = true;
					}

					responseData = await executeDocumentOperation.call(this, 'GET', indexId as string, documentId as string, undefined, qs);

					if (simple) {
						responseData = {
							_id: responseData._id,
							...responseData._source,
						};
					}
				} else if (operation === 'getAll') {
					// ----------------------------------------
					//            document: getAll
					// ----------------------------------------

					const indexId = this.getNodeParameter('indexId', i);
					const options = this.getNodeParameter('options', i) as DocumentGetAllOptions;
					const returnAll = this.getNodeParameter('returnAll', 0);
					const simple = this.getNodeParameter('simple', 0) as boolean;

					const body = {} as IDataObject;

					// Handle query parameter if provided
					if (options.query) {
						const parsedQuery = jsonParse(options.query, { errorMessage: "Invalid JSON in 'Query' option" }) as IDataObject;

						// Only validate if the user provided a query string
						if (!parsedQuery.query || typeof parsedQuery.query !== 'object' || Object.keys(parsedQuery.query as IDataObject).length === 0) {
							throw new NodeApiError(this.getNode(), {
								message: 'Invalid query structure',
								description: 'The query parameter must contain a valid "query" object. Example: {"query": {"match_all": {}}}. If you want all documents, leave the query parameter empty.',
							} as JsonObject);
						}

						Object.assign(body, parsedQuery);
					}

					// Execute search with generic function
					responseData = await executeDocumentSearch.call(
						this,
						indexId as string,
						body,
						options,
						returnAll,
						undefined,
						i,
					);

					// Apply simple mapping if requested
					if (simple) {
						responseData = applySimpleMapping(responseData);
					}
				} else if (operation === 'search') {
					// ----------------------------------------
					//             document: search
					// ----------------------------------------

					const indexId = this.getNodeParameter('indexId', i);
					const queryJson = this.getNodeParameter('query', i) as string;
					const options = this.getNodeParameter('options', i) as DocumentSearchOptions;
					const returnAll = this.getNodeParameter('returnAll', i);
					const simple = this.getNodeParameter('simple', i) as boolean;

					const body = {} as IDataObject;

					// Parse the query JSON
					try {
						const parsedQuery = jsonParse(queryJson, { errorMessage: "Invalid JSON in 'Query' parameter" }) as IDataObject;
						Object.assign(body, parsedQuery);
					} catch (error) {
						throw new NodeApiError(this.getNode(), {
							message: 'Invalid query JSON',
							description: 'The query parameter must be valid JSON. Example: {"query": {"match_all": {}}}',
						} as JsonObject);
					}

					// Execute search with generic function
					responseData = await executeDocumentSearch.call(
						this,
						indexId as string,
						body,
						options,
						returnAll,
						undefined,
						i,
					);

					// Apply simple mapping if requested
					if (simple) {
						responseData = applySimpleMapping(responseData);
					}
				} else if (operation === 'create') {
					// ----------------------------------------
					//             document: create
					// ----------------------------------------

					const indexId = this.getNodeParameter('indexId', i) as string;
					const additionalFields = this.getNodeParameter('additionalFields', i);
					const { documentId } = additionalFields;
					const dataToSend = this.getNodeParameter('dataToSend', 0) as 'defineBelow' | 'autoMapInputData';

					// Build document body
					const body = buildDocumentBody.call(this, items, i, dataToSend);

					// Handle additional fields for query string
					const qs = {} as IDataObject;
					if (Object.keys(additionalFields).length) {
						Object.assign(qs, omit(additionalFields, ['documentId']));
					}

					if (bulkOperation) {
						handleBulkOperation(bulkBody, i, 'index', indexId, documentId as string, body);
					} else {
						const method = documentId ? 'PUT' : 'POST';
						responseData = await executeDocumentOperation.call(this, method, indexId, documentId as string, body);
					}
				} else if (operation === 'update') {
					// ----------------------------------------
					//             document: update
					// ----------------------------------------

					const indexId = this.getNodeParameter('indexId', i) as string;
					const documentId = this.getNodeParameter('documentId', i) as string;
					const dataToSend = this.getNodeParameter('dataToSend', 0) as 'defineBelow' | 'autoMapInputData';

					// Build document body and wrap in "doc" for update
					const docBody = buildDocumentBody.call(this, items, i, dataToSend);
					const body = { doc: docBody };

					if (bulkOperation) {
						handleBulkOperation(bulkBody, i, 'update', indexId, documentId, body);
					} else {
						responseData = await executeDocumentOperation.call(this, 'POST', indexId, documentId, body);
					}
				}
			} else if (resource === 'index') {
				// **********************************************************************
				//                                 index
				// **********************************************************************

				// https://www.elastic.co/guide/en/openSearch/reference/current/indices.html

				if (operation === 'create') {
					const indexId = this.getNodeParameter('indexId', i) as string;
					const additionalFields = this.getNodeParameter('additionalFields', i);

					const body = {} as IDataObject;
					const qs = {} as IDataObject;

					if (Object.keys(additionalFields).length) {
						const { aliases, mappings, settings, ...rest } = additionalFields;
						Object.assign(body, aliases, mappings, settings);
						Object.assign(qs, rest);
					}

					responseData = await executeIndexOperation.call(this, 'PUT', indexId, body, qs);
					responseData = { id: indexId, ...responseData };
					delete responseData.index;
				} else if (operation === 'delete') {
					const indexId = this.getNodeParameter('indexId', i) as string;
					responseData = await executeIndexOperation.call(this, 'DELETE', indexId);
					responseData = { success: true };
				} else if (operation === 'get') {
					const indexId = this.getNodeParameter('indexId', i) as string;
					const additionalFields = this.getNodeParameter('additionalFields', i);

					const qs = {} as IDataObject;
					if (Object.keys(additionalFields).length) {
						Object.assign(qs, additionalFields);
					}

					responseData = await executeIndexOperation.call(this, 'GET', indexId, undefined, qs);
					responseData = { id: indexId, ...responseData[indexId] };
				} else if (operation === 'getAll') {
					responseData = await executeIndexOperation.call(this, 'GET', 'getAll');
					responseData = Object.keys(responseData as IDataObject).map((index) => ({
						indexId: index,
					}));

					const returnAll = this.getNodeParameter('returnAll', i);
					if (!returnAll) {
						const limit = this.getNodeParameter('limit', i);
						responseData = responseData.slice(0, limit);
					}
				}
			}

			if (!bulkOperation) {
				const executionData = this.helpers.constructExecutionMetaData(
					this.helpers.returnJsonArray(responseData as IDataObject[]),
					{ itemData: { item: i } },
				);
				returnData.push(...executionData);
			}
			if (Object.keys(bulkBody).length >= 50) {
				responseData = (await openSearchBulkApiRequest.call(this, bulkBody)) as IDataObject[];
				for (let j = 0; j < responseData.length; j++) {
					const itemData = responseData[j];
					if (itemData.error) {
						const errorData = itemData.error as IDataObject;
						const message = errorData.type as string;
						const description = errorData.reason as string;
						const itemIndex = Number.parseInt(Object.keys(bulkBody)[j]);
						if (this.continueOnFail()) {
							returnData.push(
								...this.helpers.constructExecutionMetaData(
									this.helpers.returnJsonArray({ error: message, message: itemData.error }),
									{ itemData: { item: itemIndex } },
								),
							);
							continue;
						// biome-ignore lint/style/noUselessElse: <explanation>
						} else {
							throw new NodeApiError(this.getNode(), {
								message,
								description,
								itemIndex,
							} as JsonObject);
						}
					}
					const executionData = this.helpers.constructExecutionMetaData(
						this.helpers.returnJsonArray(itemData),
						{ itemData: { item: Number.parseInt(Object.keys(bulkBody)[j]) } },
					);
					returnData.push(...executionData);
				}
				bulkBody = {};
			}
		}
		if (Object.keys(bulkBody).length) {
			responseData = (await openSearchBulkApiRequest.call(this, bulkBody)) as IDataObject[];
			for (let j = 0; j < responseData.length; j++) {
				const itemData = responseData[j];
				if (itemData.error) {
					const errorData = itemData.error as IDataObject;
					const message = errorData.type as string;
					const description = errorData.reason as string;
					const itemIndex = Number.parseInt(Object.keys(bulkBody)[j]);
					if (this.continueOnFail()) {
						returnData.push(
							...this.helpers.constructExecutionMetaData(
								this.helpers.returnJsonArray({ error: message, message: itemData.error }),
								{ itemData: { item: itemIndex } },
							),
						);
						continue;
					// biome-ignore lint/style/noUselessElse: <explanation>
					} else {
						throw new NodeApiError(this.getNode(), {
							message,
							description,
							itemIndex,
						} as JsonObject);
					}
				}
				const executionData = this.helpers.constructExecutionMetaData(
					this.helpers.returnJsonArray(itemData),
					{ itemData: { item: Number.parseInt(Object.keys(bulkBody)[j]) } },
				);
				returnData.push(...executionData);
			}
		}
		return [returnData];
	}
}
