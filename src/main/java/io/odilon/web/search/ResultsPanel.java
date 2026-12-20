/*
 * Odilon Object Storage
 * (c) kbee 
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
package io.odilon.web.search;

import java.util.ArrayList;
import java.util.List;

import org.apache.wicket.markup.html.WebMarkupContainer;
import org.apache.wicket.markup.html.panel.Panel;
import org.apache.wicket.model.IModel;
import org.apache.wicket.model.Model;

import io.odilon.log.Logger;
import io.odilon.search.SearchQuery;
import io.odilon.search.SearchResult;
import io.odilon.search.SearchService;
import io.odilon.web.ServiceLocator;
import io.wktui.struct.list.ListPanelMode;
import io.wktui.struct.list.PagedDataSource;
import io.wktui.struct.list.PagedListPanel;

/**
 * <p>
 * Results of a search: a {@link PagedListPanel} backed by the
 * {@link SearchService}. Paging is done server-side (each page is a Lucene
 * query with offset / maxResults), so the number of results is not limited and
 * nothing but the query is kept in the session. Each item displays the object
 * name (prefixed by the bucket when searching all buckets), opens the file
 * inline in a new tab on click (presigned URL), and expands to an
 * {@link ObjectExpandedPanel} with the object metadata and versions.
 * </p>
 * 
 * @author atolomei@novamens.com (Alejandro Tolomei)
 */
public class ResultsPanel extends Panel {

	private static final long serialVersionUID = 1L;

	static private Logger logger = Logger.getLogger(ResultsPanel.class.getName());

	private static final int PAGE_SIZE = 25;

	/** the query that produces the results (sort included) */
	private final SearchQuery query;

	/**
	 * whether the search was over all buckets (title displays bucket / objectName)
	 */
	private final boolean allBuckets;

	private WebMarkupContainer container;
	private PagedListPanel<SearchResult> panel;

	public ResultsPanel(String id, SearchQuery query, boolean allBuckets) {
		super(id);
		this.query = query;
		this.allBuckets = allBuckets;
		setOutputMarkupId(true);
	}

	@Override
	public void onInitialize() {
		super.onInitialize();

		this.container = new WebMarkupContainer("container");
		this.container.setOutputMarkupId(true);
		add(this.container);

		this.panel = new PagedListPanel<SearchResult>("contents", new ResultsDataSource(this.query)) {

			private static final long serialVersionUID = 1L;

			@Override
			protected Panel getListItemPanel(IModel<SearchResult> model, ListPanelMode mode) {
				return new SearchResultItemPanel("row-element", model, allBuckets);
			}

			@Override
			protected WebMarkupContainer getListItemExpandedPanel(IModel<SearchResult> model, ListPanelMode mode) {
				return new ObjectExpandedPanel("expanded-panel", model);
			}
		};

		this.panel.setBorder(false);
		this.panel.setHasExpander(true);
		this.panel.setPageSize(PAGE_SIZE);
		this.panel.setListPanelMode(ListPanelMode.TITLE_TEXT);

		this.container.add(this.panel);
	}

	/**
	 * Page-oriented view of a {@link SearchQuery}. The query is copied on every
	 * fetch so the original is never modified.
	 */
	private static class ResultsDataSource implements PagedDataSource<SearchResult> {

		private static final long serialVersionUID = 1L;

		private final SearchQuery query;

		ResultsDataSource(SearchQuery query) {
			this.query = query;
		}

		@Override
		public List<SearchResult> fetch(long offset, long limit) {
			try {
				SearchQuery q = copy();
				q.offset = (int) offset;
				q.maxResults = (int) limit;
				List<SearchResult> list = getSearchService().search(q);
				return (list != null) ? list : new ArrayList<SearchResult>();
			} catch (Exception e) {
				logger.error(e);
				return new ArrayList<SearchResult>();
			}
		}

		@Override
		public long size() {
			try {
				return getSearchService().count(this.query);
			} catch (Exception e) {
				logger.error(e);
				return UNKNOWN_SIZE;
			}
		}

		@Override
		public IModel<SearchResult> model(SearchResult item) {
			return Model.of(item);
		}

		private SearchQuery copy() {
			SearchQuery q = new SearchQuery();
			q.bucketName = query.bucketName;
			q.q = query.q;
			q.objectName = query.objectName;
			q.fileName = query.fileName;
			q.lastModifiedFrom = query.lastModifiedFrom;
			q.lastModifiedTo = query.lastModifiedTo;
			if (query.metadata != null)
				q.metadata.putAll(query.metadata);
			q.sort = query.sort;
			return q;
		}

		private SearchService getSearchService() {
			return ServiceLocator.getInstance().getBean(SearchService.class);
		}
	}
}
