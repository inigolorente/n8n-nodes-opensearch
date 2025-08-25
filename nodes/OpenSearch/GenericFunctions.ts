import type {
	IExecuteFunctions,
	IDataObject,
	INodeExecutionData,
	JsonObject,
	IHttpRequestOptions,
	IHttpRequestMethods,
} from 'n8n-workflow';
import { NodeApiError } from 'n8n-workflow';

import type { OpenSearchApiCredentials } from './types';

export async function openSearchBulkApiRequest(this: IExecuteFunctions, body: IDataObject) {
	const { baseUrl, ignoreSSLIssues } = (await this.getCredentials(
		'openSearchApi',
	)) as OpenSearchApiCredentials;

	// biome-ignore lint/style/useTemplate: <explanation>
	const bulkBody = Object.values(body).flat().join('\n') + '\n';

	const options: IHttpRequestOptions = {
		method: 'POST',
		headers: { 'Content-Type': 'application/x-ndjson' },
		body: bulkBody,
		url: `${baseUrl}/_bulk`,
		skipSslCertificateValidation: ignoreSSLIssues,
		returnFullResponse: true,
		ignoreHttpStatusErrors: true,
	};

	const response = await this.helpers.httpRequestWithAuthentication.call(
		this,
		'openSearchApi',
		options,
	);

	if (response.statusCode > 299) {
		if (this.continueOnFail()) {
			return Object.values(body).map((_) => ({ error: response.body.error }));
		// biome-ignore lint/style/noUselessElse: <explanation>
		} else {
			throw new NodeApiError(this.getNode(), { error: response.body.error } as JsonObject);
		}
	}

	return response.body.items.map((item: IDataObject) => {
		return {
			...(item.index as IDataObject),
			...(item.update as IDataObject),
			...(item.create as IDataObject),
			...(item.delete as IDataObject),
			...(item.error as IDataObject),
		};
	});
}

export async function openSearchApiRequest(
	this: IExecuteFunctions,
	method: IHttpRequestMethods,
	endpoint: string,
	body: IDataObject = {},
	qs: IDataObject = {},
) {
	const { baseUrl, ignoreSSLIssues } = (await this.getCredentials(
		'openSearchApi',
	)) as OpenSearchApiCredentials;

	const options: IHttpRequestOptions = {
		method,
		body,
		qs,
		url: `${baseUrl}${endpoint}`,
		json: true,
		skipSslCertificateValidation: ignoreSSLIssues,
	};

	if (!Object.keys(body).length) {
		// biome-ignore lint/performance/noDelete: <explanation>
		delete options.body;
	}

	if (!Object.keys(qs).length) {
		// biome-ignore lint/performance/noDelete: <explanation>
		delete options.qs;
	}

	try {
		return await this.helpers.httpRequestWithAuthentication.call(this, 'openSearchApi', options);
	} catch (error) {
		throw new NodeApiError(this.getNode(), error as JsonObject);
	}
}

export async function openSearchApiRequestAllItems(
	this: IExecuteFunctions,
	indexId: string,
	body: IDataObject = {},
	qs: IDataObject = {},
// biome-ignore lint/suspicious/noExplicitAny: <explanation>
): Promise<any> {
	//https://www.elastic.co/guide/en/elasticsearch/reference/7.16/paginate-search-results.html#search-after
	try {
		//create a point in time (PIT) to preserve the current index state over your searches
		let pit = (
			await openSearchApiRequest.call(this, 'POST', `/${indexId}/_pit`, {}, { keep_alive: '1m' })
		)?.id as string;

		let returnData: IDataObject[] = [];
		// biome-ignore lint/suspicious/noImplicitAnyLet: <explanation>
		let responseData;
		let searchAfter: string[] = [];

		const requestBody: IDataObject = {
			...body,
			size: 10000,
			pit: {
				id: pit,
				keep_alive: '1m',
			},
			track_total_hits: false, //Disable the tracking of total hits to speed up pagination
		};

		// Always use POST for PIT searches as they require a body
		responseData = await openSearchApiRequest.call(this, 'POST', '/_search', requestBody, qs);
		if (responseData?.hits?.hits) {
			returnData = returnData.concat(responseData.hits.hits as IDataObject[]);
			const lastHitIndex = responseData.hits.hits.length - 1;
			//Sort values for the last returned hit with the tiebreaker value
			searchAfter = responseData.hits.hits[lastHitIndex].sort;
			//Update id for the point in time
			pit = responseData.pit_id;
		} else {
			return [];
		}

		while (true) {
			requestBody.search_after = searchAfter;
			requestBody.pit = { id: pit, keep_alive: '1m' };

			responseData = await openSearchApiRequest.call(this, 'POST', '/_search', requestBody, qs);

			if (responseData?.hits?.hits?.length) {
				returnData = returnData.concat(responseData.hits.hits as IDataObject[]);
				const lastHitIndex = responseData.hits.hits.length - 1;
				searchAfter = responseData.hits.hits[lastHitIndex].sort;
				pit = responseData.pit_id;
			} else {
				break;
			}
		}

		await openSearchApiRequest.call(this, 'DELETE', '/_pit', { id: pit });

		return returnData;
	} catch (error) {
		throw new NodeApiError(this.getNode(), error as JsonObject);
	}
}

// Generic function to execute document search with pagination and scroll support
export async function executeDocumentSearch(
	this: IExecuteFunctions,
	indexId: string,
	body: IDataObject,
	options: IDataObject,
	returnAll: boolean,
	limit?: number,
	itemIndex: number = 0,
// biome-ignore lint/suspicious/noExplicitAny: <explanation>
): Promise<any> {
	const qs = {} as IDataObject;
	const scrollTime = options.scrollTime as number;
	
	// Apply options to query string
	if (Object.keys(options).length) {
		const { scrollTime: optScrollTime, ...rest } = options;
		Object.assign(qs, rest);
		qs._source = true;
	}

	// Determine if we need POST (complex query) or can use GET (simple or no query)
	const hasComplexQuery = Object.keys(body).length > 0;
	const method = hasComplexQuery ? 'POST' : 'GET';

	let responseData;

	if (returnAll) {
		if (scrollTime && scrollTime > 0) {
			// Use scroll API for pagination
			qs.size = 10000;
			responseData = await openSearchApiRequestWithScroll.call(
				this,
				indexId as string,
				body,
				qs,
				scrollTime,
			);
		} else {
			//Defines the number of hits to return. Defaults to 10. By default, you cannot page through more than 10,000 hits
			qs.size = 10000;
			if (qs.sort) {
				responseData = await openSearchApiRequestAllItems.call(
					this,
					indexId as string,
					body,
					qs,
				);
			} else {
				responseData = await openSearchApiRequest.call(
					this,
					method,
					`/${indexId}/_search`,
					hasComplexQuery ? body : {},
					qs,
				);
				responseData = responseData.hits.hits;
			}
		}
	} else {
		const searchLimit = limit || this.getNodeParameter('limit', itemIndex);

		if (scrollTime && scrollTime > 0) {
			// Use scroll API with limit
			qs.size = Math.min(searchLimit, 10000);
			responseData = await openSearchApiRequestWithScroll.call(
				this,
				indexId as string,
				body,
				qs,
				scrollTime,
				searchLimit,
			);
		} else {
			// Use standard pagination
			qs.size = searchLimit;
			responseData = await openSearchApiRequest.call(
				this,
				method,
				`/${indexId}/_search`,
				hasComplexQuery ? body : {},
				qs,
			);
			responseData = responseData.hits.hits;
		}
	}

	return responseData;
}

// Function to apply simple mapping to search results
export function applySimpleMapping(responseData: IDataObject[]): IDataObject[] {
	return responseData.map((item: IDataObject) => {
		return {
			_id: item._id,
			...(item._source as IDataObject),
		};
	});
}

// Function to build document body from input data
export function buildDocumentBody(
	this: IExecuteFunctions,
	items: INodeExecutionData[],
	itemIndex: number,
	dataToSend: 'defineBelow' | 'autoMapInputData',
): IDataObject {
	const body: IDataObject = {};

	if (dataToSend === 'defineBelow') {
		const fields = this.getNodeParameter('fieldsUi.fieldValues', itemIndex, []) as Array<{ fieldId: string; fieldValue: string }>;
		fields.forEach(({ fieldId, fieldValue }) => (body[fieldId] = fieldValue));
	} else {
		const inputData = items[itemIndex].json;
		const rawInputsToIgnore = this.getNodeParameter('inputsToIgnore', itemIndex) as string;
		const inputsToIgnore = rawInputsToIgnore.split(',').map((c) => c.trim());

		for (const key of Object.keys(inputData)) {
			if (inputsToIgnore.includes(key)) continue;
			body[key] = inputData[key];
		}
	}

	return body;
}

// Function to handle bulk operations
export function handleBulkOperation(
	bulkBody: IDataObject,
	itemIndex: number,
	operationType: 'delete' | 'index' | 'update',
	indexId: string,
	documentId?: string,
	documentBody?: IDataObject,
): void {
	const bulkOperation: IDataObject = {};
	bulkOperation[operationType] = {
		_index: indexId,
		_id: documentId,
	};

	bulkBody[itemIndex] = JSON.stringify(bulkOperation);

	if (documentBody && (operationType === 'index' || operationType === 'update')) {
		bulkBody[itemIndex] += `\n${JSON.stringify(documentBody)}`;
	}
}

// Generic function for simple document operations (get, delete)
export async function executeDocumentOperation(
	this: IExecuteFunctions,
	method: 'GET' | 'DELETE' | 'PUT' | 'POST',
	indexId: string,
	documentId?: string,
	body?: IDataObject,
	qs?: IDataObject,
): Promise<any> {
	let endpoint: string;
	
	if (documentId) {
		endpoint = `/${indexId}/_doc/${documentId}`;
		if (method === 'POST') {
			endpoint = `/${indexId}/_update/${documentId}`;
		}
	} else {
		endpoint = `/${indexId}/_doc`;
	}

	return await openSearchApiRequest.call(this, method, endpoint, body || {}, qs || {});
}

// Generic function for index operations
export async function executeIndexOperation(
	this: IExecuteFunctions,
	method: 'GET' | 'DELETE' | 'PUT',
	indexId: string,
	body?: IDataObject,
	qs?: IDataObject,
): Promise<any> {
	let endpoint: string;
	
	if (method === 'GET' && indexId === 'getAll') {
		endpoint = '/_aliases';
		indexId = '';
	} else {
		endpoint = `/${indexId}`;
	}

	return await openSearchApiRequest.call(this, method, endpoint, body || {}, qs || {});
}

export async function openSearchApiRequestWithScroll(
	this: IExecuteFunctions,
	indexId: string,
	body: IDataObject = {},
	qs: IDataObject = {},
	scrollTime: number = 1,
	limit?: number,
// biome-ignore lint/suspicious/noExplicitAny: <explanation>
): Promise<any> {
	try {
		let returnData: IDataObject[] = [];
		// biome-ignore lint/suspicious/noImplicitAnyLet: <explanation>
		let responseData;
		let scrollId: string | undefined;

		// Initial search request with scroll
		const scrollTimeString = `${scrollTime}m`;
		const initialQs = { ...qs, scroll: scrollTimeString };

		// Determine if we need POST (complex query) or can use GET (simple or no query)
		const hasComplexQuery = Object.keys(body).length > 0;
		const method = hasComplexQuery ? 'POST' : 'GET';

		responseData = await openSearchApiRequest.call(this, method, `/${indexId}/_search`, hasComplexQuery ? body : {}, initialQs);

		if (responseData?.hits?.hits) {
			returnData = returnData.concat(responseData.hits.hits as IDataObject[]);
			scrollId = responseData._scroll_id;
		} else {
			return [];
		}

		// Continue scrolling until no more results or limit reached
		while (scrollId && responseData?.hits?.hits?.length > 0 && (!limit || returnData.length < limit)) {
			const scrollBody = {
				scroll: scrollTimeString,
				scroll_id: scrollId,
			};

			responseData = await openSearchApiRequest.call(this, 'POST', '/_search/scroll', scrollBody);

			if (responseData?.hits?.hits?.length > 0) {
				const hits = responseData.hits.hits as IDataObject[];
				// Update scroll_id for next request
				scrollId = responseData._scroll_id;
				
				// If we have a limit, only add the hits we need
				if (limit && returnData.length + hits.length > limit) {
					const remaining = limit - returnData.length;
					returnData = returnData.concat(hits.slice(0, remaining));
					break;
				} else {
					returnData = returnData.concat(hits);
				}
			} else {
				// No more results, break and clear scroll
				break;
			}
		}

		// Clear scroll context
		if (scrollId) {
			try {
				await openSearchApiRequest.call(this, 'DELETE', '/_search/scroll', { scroll_id: scrollId });
			} catch (error) {
				// Ignore cleanup errors
			}
		}

		return returnData;
	} catch (error) {
		throw new NodeApiError(this.getNode(), error as JsonObject);
	}
}
