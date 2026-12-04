/*

Copyright (c) 2000-2019 Board of Trustees of Leland Stanford Jr. University,
all rights reserved.

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.  IN NO EVENT SHALL
STANFORD UNIVERSITY BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY,
WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR
IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

Except as contained in this notice, the name of Stanford University shall not
be used in advertising or otherwise to promote the sale, use or other dealings
in this Software without prior written authorization from Stanford University.

*/

package org.lockss.repository;

import java.io.*;
import java.util.*;
import org.apache.commons.collections4.*;
import org.apache.commons.collections4.iterators.*;

import org.lockss.app.*;
import org.lockss.config.*;
import org.lockss.daemon.status.*;
import org.lockss.state.ArchivalUnitStatus;
import org.lockss.util.*;
import org.lockss.util.os.*;
import org.lockss.util.storage.*;
import org.lockss.util.rest.exception.LockssRestHttpException;
import org.lockss.util.rest.repo.util.ArtifactCache;
import org.lockss.util.rest.repo.LockssRepository;
import org.lockss.util.rest.repo.model.Artifact;
import org.lockss.util.rest.repo.model.ArtifactData;
import org.lockss.util.rest.repo.model.AuSize;
import org.lockss.util.rest.repo.model.RepositoryInfo;
import org.lockss.util.rest.repo.RestLockssRepository;
import org.springframework.http.HttpStatus;

/**
 * Status tables for V2 LockssRepository: namespaces, auids, artifacts
 */
public class LockssRepositoryStatus {
  private static Logger log = Logger.getLogger("RepositoryStatus");

  public static final String PREFIX = Configuration.PREFIX + "repoStatus.";

  /**
   * The default maximum number of artifacts to display in a single page.
   */
  public static final String PARAM_MAX_ARTIFACTS_TO_DISPLAY =
      PREFIX + "artifactsPerPage";
  static final int DEFAULT_MAX_ARTIFACTS_TO_DISPLAY = 1000;


  public static final String SERVICE_STATUS_TABLE_NAME = "RepositoriesTable";
  public static final String REPO_STATUS_TABLE_NAME = "RepositoryTable";
  public static final String AUIDS_STATUS_TABLE_NAME = "NamespaceTable";
  public static final String ARTIFACTS_STATUS_TABLE_NAME = "ArtifactsTable";
  //  public static final String SPACE_TABLE_NAME = "RepositorySpace";

  public static final String AU_STATUS_TABLE_NAME =
    ArchivalUnitStatus.AU_STATUS_TABLE_NAME;

  public static final String PROP_ALL_VERSIONS = "allVersions";

  static void registerAccessors(LockssDaemon daemon, StatusService statusServ) {
    statusServ.registerStatusAccessor(SERVICE_STATUS_TABLE_NAME,
				      new RepoNamespacesStatusAccessor(daemon));
    statusServ.registerStatusAccessor(REPO_STATUS_TABLE_NAME,
				      new RepoDetailStatusAccessor(daemon));
    statusServ.registerStatusAccessor(AUIDS_STATUS_TABLE_NAME,
				      new NamespaceAuidsStatusAccessor(daemon));
    statusServ.registerStatusAccessor(ARTIFACTS_STATUS_TABLE_NAME,
				      new AuidArtifactsStatusAccessor(daemon));
    statusServ.registerOverviewAccessor(SERVICE_STATUS_TABLE_NAME,
					new Overview(daemon));

  }

  static void unregisterAccessors(StatusService statusServ) {
    statusServ.unregisterStatusAccessor(SERVICE_STATUS_TABLE_NAME);
    statusServ.unregisterStatusAccessor(REPO_STATUS_TABLE_NAME);
    statusServ.unregisterStatusAccessor(AUIDS_STATUS_TABLE_NAME);
    statusServ.unregisterStatusAccessor(ARTIFACTS_STATUS_TABLE_NAME);
    statusServ.unregisterOverviewAccessor(SERVICE_STATUS_TABLE_NAME);
  }

  static final String REPO_NOT_AVAILABLE = "Not available";

  /** Return the text to display in place of a repository's disk usage when
   * the repository couldn't supply it.  If the repository service said it
   * isn't ready, this is the explanation it sent. */
  static String getUnavailableReason(IOException e) {
    if (e instanceof LockssRestHttpException lrhe) {
      // Other sources of 503 don't set APPLICATION_ERROR, and their
      // messages aren't meant for display
      if (lrhe.getHttpStatus() == HttpStatus.SERVICE_UNAVAILABLE &&
          lrhe.getServerErrorType() ==
          LockssRestHttpException.ServerErrorType.APPLICATION_ERROR &&
          !StringUtil.isNullString(lrhe.getServerErrorMessage())) {
        return lrhe.getServerErrorMessage();
      }
    }
    return REPO_NOT_AVAILABLE;
  }

  // Base class
  static abstract class AbstractRepoStatusAccessor implements StatusAccessor {
    protected LockssDaemon daemon;
    protected RepositoryManager repoMgr;

    AbstractRepoStatusAccessor(LockssDaemon daemon) {
      this.daemon = daemon;
      repoMgr = daemon.getRepositoryManager();
    }
  }

  /** Display list of all Namespaces on all known repositories */
  static class RepoNamespacesStatusAccessor extends AbstractRepoStatusAccessor {

    private static final List columnDescriptors = ListUtil.list
      (
       new ColumnDescriptor("type", "Type", ColumnDescriptor.TYPE_STRING),
       new ColumnDescriptor("path", "URL / Path", ColumnDescriptor.TYPE_STRING),
       new ColumnDescriptor("size", "Size", ColumnDescriptor.TYPE_STRING),
       new ColumnDescriptor("free", "Free", ColumnDescriptor.TYPE_STRING),
       new ColumnDescriptor("full", "%Full", ColumnDescriptor.TYPE_STRING),
       new ColumnDescriptor("ns", "Namespace", ColumnDescriptor.TYPE_STRING),
       new ColumnDescriptor("aus", "AUs", ColumnDescriptor.TYPE_INT)
       );

    private static final List sortRules =
      ListUtil.list(new StatusTable.SortRule("type", true),
		    new StatusTable.SortRule("path", true),
		    new StatusTable.SortRule("ns", true));

    RepoNamespacesStatusAccessor(LockssDaemon daemon) {
      super(daemon);
    }

    public String getDisplayName() {
      return "Repositories and Namespaces";
    }

    public void populateTable(StatusTable table)
        throws StatusService.NoSuchTableException {
      table.setColumnDescriptors(columnDescriptors);
      table.setDefaultSortRules(sortRules);
      table.setRows(getRows());
    }

    public boolean requiresKey() {
      return false;
    }

    // This is awkward because RepoSpec is a {repo, namespace} pair but
    // we're showing both repo status and namespace status.  Logicially it
    // should be two different tables but that would be more trouble for
    // users.
    private List getRows() {
      List rows = new ArrayList();
      for (RepoSpec rs : repoMgr.getAllRepoSpecs()) {
	LockssRepository repo = rs.getRepository();
        Map row = new HashMap();
        boolean isAvailable = true;
        try {
          PlatformUtil.DF repoDf = repoMgr.fetchRepositoryDF(rs.getSpec());
          row.put("size", StringUtil.sizeKBToString(repoDf.getSize()));
          row.put("free", StringUtil.sizeKBToString(repoDf.getAvail()));
          row.put("full", repoDf.getPercentString());
        } catch (IOException e) {
          log.warning("Couldn't get repository disk usage: " + e.getMessage());
          isAvailable = false;
          row.put("size", getUnavailableReason(e));
        }
        row.put("type", rs.getType());
        if (!StringUtil.isNullString(rs.getPath())) {
          StatusTable.Reference path =
            new StatusTable.Reference(rs.getPath(),
                                      REPO_STATUS_TABLE_NAME,
                                      rs.getSpec());
          row.put("path", path);
        }
        String ns = rs.getNamespace();
        RepoSpec rsn = rs.withNamespace(ns);
        row.put("ns",
                new StatusTable.Reference(ns,
                                          AUIDS_STATUS_TABLE_NAME,
                                          rsn.getSpec()));
        if (isAvailable) {
          try {
            row.put("aus",
                    new StatusTable.Reference(IterableUtils.size(repo.getAuIds(ns)),
                                              AUIDS_STATUS_TABLE_NAME,
                                              rsn.getSpec()));
          } catch (IOException e) {
            log.warning("Couldn't get AU count", e);
          }
        }
        rows.add(row);
      }
      return rows;
    }

  }

  /** Display scalar info about a LockssRepository */
  static class RepoDetailStatusAccessor extends AbstractRepoStatusAccessor {

    private static final List columnDescriptors = Collections.EMPTY_LIST;

    RepoDetailStatusAccessor(LockssDaemon daemon) {
      super(daemon);
    }

    public String getDisplayName() {
      return "Repository Info";
    }

    public void populateTable(StatusTable table)
        throws StatusService.NoSuchTableException {
      String key = table.getKey();
      RepoSpec rs = repoMgr.getV2Repository(key);
//       table.setColumnDescriptors(columnDescriptors);
//       table.setDefaultSortRules(sortRules);
//       table.setRows(getRows(table, rs));
      table.setSummaryInfo(getSummaryInfo(table, rs));
    }

    public boolean requiresKey() {
      return true;
    }


    private String storageStats(StorageInfo si) {
      StringBuilder sb = new StringBuilder();
      sb.append(StringUtil.sizeKBToString(si.getSizeKB()));
      sb.append(", ");
      sb.append(StringUtil.sizeKBToString(si.getAvailKB()));
      sb.append(" free, ");
      sb.append(StringUtil.sizeKBToString(si.getUsedKB()));
      sb.append(" (");
      sb.append(si.getPercentUsedString());
      sb.append(")");
      sb.append(" used");
      if (!StringUtil.isNullString(si.getPath())) {
	sb.append(", at ");
	sb.append(si.getPath());
      }
      return sb.toString();
    }

    private List getSummaryInfo(StatusTable table, RepoSpec rs) {
      List res = new ArrayList();
      res.add(new StatusTable.SummaryInfo("Spec",
					  ColumnDescriptor.TYPE_STRING,
					  rs.getSpec()));
      LockssRepository repo = rs.getRepository();
      try {
	RepositoryInfo ri = repo.getRepositoryInfo();
	StorageInfo dsi = ri.getStoreInfo();
	res.add(new StatusTable.SummaryInfo("Datastore",
					    ColumnDescriptor.TYPE_STRING,
					    ( dsi.getType() + ": " +
					      storageStats(dsi))));
	if (dsi.getComponents() != null) {
	  for (StorageInfo csi : dsi.getComponents()) {
	    res.add(new StatusTable.SummaryInfo("Basedir",
						ColumnDescriptor.TYPE_STRING,
						storageStats(csi)).setIndent(2));
	  }
	}
	StorageInfo isi = ri.getIndexInfo();
	res.add(new StatusTable.SummaryInfo("Index",
					    ColumnDescriptor.TYPE_STRING,
					    ( isi.getType() + ": " +
					      storageStats(isi))));
      } catch (IOException e) {
	log.error("Coudln't get RepositoryInfo for " + rs, e);
      }

      int refetchedForContent = -1;
      if (repo instanceof RestLockssRepository) {
	RestLockssRepository rrepo = (RestLockssRepository)repo;
	ArtifactCache artCache = rrepo.getArtifactCache();
	if (artCache.isEnabled()) {
	  ArtifactCache.Stats stats = artCache.getStats();
	  refetchedForContent = stats.getRefetchedForContent();
	  String artStats =
	    String.format("%d hits, %d iter hits, %d misses, %d stores, %d invalidates",
			  stats.getCacheHits(),
			  stats.getCacheIterHits(),
			  stats.getCacheMisses(),
			  stats.getCacheStores(),
			  stats.getCacheInvalidates());
	  res.add(new StatusTable.SummaryInfo("Artifact cache",
					      ColumnDescriptor.TYPE_STRING,
					      artStats));
	  if (artCache.isInstrumented()) {
	    String hist = makeHist(stats.getArtHist(),
				   stats.getMaxArtSize());
	    res.add(new StatusTable.SummaryInfo("Histogram",
						ColumnDescriptor.TYPE_STRING,
						hist));
	    String iterHist = makeHist(stats.getArtIterHist(),
				       stats.getMaxArtSize());
	    res.add(new StatusTable.SummaryInfo("Iter hist",
						ColumnDescriptor.TYPE_STRING,
						iterHist));
	  }
	  String dataStats =
	    String.format("%d hits, %d misses, %d stores",
			  stats.getDataCacheHits(),
			  stats.getDataCacheMisses(),
			  stats.getDataCacheStores());
	  res.add(new StatusTable.SummaryInfo("ArtifactData cache",
					      ColumnDescriptor.TYPE_STRING,
					      dataStats));
	  if (artCache.isInstrumented()) {
	    String hist = makeHist(stats.getArtDataHist(),
				   stats.getMaxArtDataSize());
	    res.add(new StatusTable.SummaryInfo("Histogram",
						ColumnDescriptor.TYPE_STRING,
						hist));
	  }
          res.add(new StatusTable.SummaryInfo("Cache Flushes",
                                              ColumnDescriptor.TYPE_INT,
                                              stats.getCacheFlushes()));
	} else if (rrepo.isArtifactCacheEnabled()) {
	  res.add(new StatusTable.SummaryInfo("Artifact cache",
					      ColumnDescriptor.TYPE_STRING,
					      "enabling (waiting for confirmation from repository service)"));
	}
	if (table.getOptions().get(StatusTable.OPTION_DEBUG_USER)) {
	  ArtifactData.Stats adStats = ArtifactData.getStats();
	  StringBuilder sb = new StringBuilder();
	  sb.append(adStats.getTotalAllocated());
	  sb.append(" total, ");
	  sb.append(adStats.getWithContent());
	  sb.append(" w/ content, ");
	  if (refetchedForContent >= 0) {
	    sb.append(refetchedForContent);
	    sb.append(" refetched for content, ");
	  }
	  sb.append(StringUtil.numberOfUnits(adStats.getInputUsed(), "InputStream"));
	  sb.append(" used, ");
	  sb.append(adStats.getInputUnused() + " unused");
	  if (adStats.getUnreleased() > 0) {
	    sb.append(", ");
	    sb.append(adStats.getUnreleased() + " unreleased");
	  }
	  res.add(new StatusTable.SummaryInfo("ArtifactData",
					      ColumnDescriptor.TYPE_STRING,
					      sb.toString()));
	}
      }
      return res;
    }
  }

  private static String makeHist(int[] hist, int max) {
    return String.format("%d-%d by %ds: %s", 1, max, max / hist.length,
			 StringUtil.separatedString(hist, ", "));
  }

  /** Display list of AUIDs in a Namespace */
  static class NamespaceAuidsStatusAccessor
    extends AbstractRepoStatusAccessor {

    private static final List columnDescriptors = ListUtil.list
      (new ColumnDescriptor("auid", "AUID", ColumnDescriptor.TYPE_STRING),
       new ColumnDescriptor("size", "Size", ColumnDescriptor.TYPE_INT),
       new ColumnDescriptor("sizeall", "All Versions", ColumnDescriptor.TYPE_INT),
       new ColumnDescriptor("ondisk", "On Disk", ColumnDescriptor.TYPE_INT)
       );

    private static final List sortRules =
      ListUtil.list(new StatusTable.SortRule("auid", true));

    NamespaceAuidsStatusAccessor(LockssDaemon daemon) {
      super(daemon);
    }

    public String getDisplayName() {
      return "AUIDs in Namespace";
    }

    public void populateTable(StatusTable table)
        throws StatusService.NoSuchTableException {
      String key = table.getKey();
      RepoSpec rs = repoMgr.getV2Repository(key);
      table.setTitle("AUIDs in Namespace " + rs.getNamespace());
      table.setColumnDescriptors(columnDescriptors);
      table.setDefaultSortRules(sortRules);
      SizeStats stats = new SizeStats();
      table.setRows(getRows(table, rs, stats));
      table.setSummaryInfo(getSummaryInfo(rs, stats));
    }

    public boolean requiresKey() {
      return true;
    }

    private List getRows(StatusTable table, RepoSpec rs, SizeStats stats) {
      LockssRepository repo = rs.getRepository();
      List rows = new ArrayList();
      try {
        String ns = rs.getNamespace();
	for (String auid : repo.getAuIds(ns)) {
	  Map row = new HashMap();
	  StatusTable.Reference auidRef =
	    new StatusTable.Reference(auid,
				      ARTIFACTS_STATUS_TABLE_NAME,
				      rs.getSpec())
	    .setProperty("auid", auid);
	  row.put("auid", auidRef);
	  try {
            AuSize aus = repo.auSize(rs.getNamespace(), auid);
	    row.put("size", aus.getTotalLatestVersions());
            stats.count++;
            stats.size += aus.getTotalLatestVersions();
	    row.put("sizeall", aus.getTotalAllVersions());
            stats.allVer += aus.getTotalAllVersions();
            if (aus.getTotalWarcSize() != null) {
              row.put("ondisk", aus.getTotalWarcSize());
              stats.onDisk += aus.getTotalWarcSize();
            }
	  } catch (IOException e) {
	    log.warning("Couldn't get AU size", e);
	  }
	  rows.add(row);
	}
      } catch (IOException e) {
	log.warning("Couldn't get AU list for namespace: " + rs.getSpec(), e);
      }	
      return rows;
    }

    private List getSummaryInfo(RepoSpec rs, SizeStats stats) {
      List res = new ArrayList();
      res.add(new StatusTable.SummaryInfo("Namespace",
					  ColumnDescriptor.TYPE_STRING,
					  rs.getNamespace()));
      res.add(new StatusTable.SummaryInfo("# AUIDs",
					  ColumnDescriptor.TYPE_INT,
					  stats.count));
      res.add(new StatusTable.SummaryInfo("Total content size",
					  ColumnDescriptor.TYPE_STRING,
					  StringUtil.sizeToString(stats.size)));
      res.add(new StatusTable.SummaryInfo("All versions",
					  ColumnDescriptor.TYPE_STRING,
					  StringUtil.sizeToString(stats.allVer)));
      res.add(new StatusTable.SummaryInfo("On disk",
					  ColumnDescriptor.TYPE_STRING,
					  StringUtil.sizeToString(stats.onDisk)));
      return res;
    }
  }

  private static class SizeStats {
    int count;
    long size;
    long allVer;
    long onDisk;
  }

  /** Display list of Artifacts in a an AUID (in a Namespace) */
  static class AuidArtifactsStatusAccessor extends AbstractRepoStatusAccessor {
    private static final List columnDescriptors = ListUtil.list
      (new ColumnDescriptor("url", "URL", ColumnDescriptor.TYPE_STRING),
       new ColumnDescriptor("version", "Version", ColumnDescriptor.TYPE_INT),
       new ColumnDescriptor("size", "Size", ColumnDescriptor.TYPE_INT),
       new ColumnDescriptor("collected", "Collected at",
			    ColumnDescriptor.TYPE_DATE)
       );

    private static final List sortRules =
        ListUtil.list(new StatusTable.SortRule("sort", true));

    AuidArtifactsStatusAccessor(LockssDaemon daemon) {
      super(daemon);
    }

    public String getDisplayName() {
      return "Artifacts in AU";
    }

    public void populateTable(StatusTable table)
        throws StatusService.NoSuchTableException {
      String key = table.getKey();
      RepoSpec rs = repoMgr.getV2Repository(key);
      String auid = table.getProperty("auid");
      table.setTitle(getDisplayName());
      table.setColumnDescriptors(columnDescriptors);
      table.setDefaultSortRules(sortRules);
      table.setRows(getRows(table, rs, auid));
      table.setSummaryInfo(getSummaryInfo(table, rs, auid));
    }

    public boolean requiresKey() {
      return true;
    }

    private List getRows(StatusTable table, RepoSpec rs, String auid) {
      LockssRepository repo = rs.getRepository();
      int defaultNumRows =
	CurrentConfig.getIntParam(PARAM_MAX_ARTIFACTS_TO_DISPLAY,
				  DEFAULT_MAX_ARTIFACTS_TO_DISPLAY);
      int startRow = table.getStartRow();
      int numRows = table.getNumRows(defaultNumRows);

      // Adds the additional "auid" prop to the Next & Prev References
      java.util.function.Consumer refModifier =
	new java.util.function.Consumer<StatusTable.Reference>() {
	  public void accept(StatusTable.Reference ref) {
	    ref.setProperty("auid", auid);
	  }};

      List rows = new ArrayList();
      table.addPrevRowsLink(rows, "url", startRow, numRows, refModifier);

      Iterator<Artifact> artIter;
      try {
        if (StringUtil.isNullString(table.getProperty(PROP_ALL_VERSIONS))) {
          artIter = repo.getArtifacts(rs.getNamespace(), auid).iterator();
        } else {
          artIter = repo.getArtifactsAllVersions(rs.getNamespace(), auid).iterator();
        }
      } catch (IOException e) {
	throw new RuntimeException("Error getting Artifact Iterator", e);
      }
      int endRow1 = startRow + numRows; // end row + 1
      for (int curRow = 0; (curRow < endRow1) && artIter.hasNext(); curRow++) {
        Artifact art = artIter.next();
        if (curRow < startRow) {
          continue;
        }
	Map row = makeRow(rs, art);
	row.put("sort", Integer.valueOf(curRow));
	rows.add(row);
      }
      if (artIter.hasNext()) {
        // add 'next'
        rows.add(table.makeOtherRowsLink("url", true, endRow1, numRows,
					 refModifier));
      }
      return rows;
    }

    Map makeRow(RepoSpec rs, Artifact art) {
      Map row = new HashMap();
      row.put("url", art.getUri());
      row.put("size", art.getContentLength());
      row.put("version", art.getVersion());
      row.put("collected", art.getCollectionDate());
      return row;
    }

    private List getSummaryInfo(StatusTable table, RepoSpec rs, String auid) {
      List res = new ArrayList();
      res.add(new StatusTable.SummaryInfo("AUID",
					  ColumnDescriptor.TYPE_STRING,
					  auid));
      res.add(new StatusTable.SummaryInfo("Namespace",
					  ColumnDescriptor.TYPE_STRING,
					  rs.getNamespace()));

      if (StringUtil.isNullString(table.getProperty(PROP_ALL_VERSIONS))) {
	StatusTable.Reference allVers =
	  new StatusTable.Reference("Show All Versions",
				    ARTIFACTS_STATUS_TABLE_NAME,
				    table.getKey())
          .setProperty(PROP_ALL_VERSIONS, "1")
          .setProperty("auid", auid);
	res.add(new StatusTable.SummaryInfo(null,
					    ColumnDescriptor.TYPE_STRING,
					    allVers));
      } else {
	StatusTable.Reference latestVer =
	  new StatusTable.Reference("Show Latest Version",
				    ARTIFACTS_STATUS_TABLE_NAME,
				    table.getKey())
          .setProperty("auid", auid);
	res.add(new StatusTable.SummaryInfo(null,
					    ColumnDescriptor.TYPE_STRING,
					    latestVer));
      }
      return res;
    }
  }

  static class Overview implements OverviewAccessor {

    private LockssDaemon daemon;
    private RepositoryManager repoMgr;

    public Overview(LockssDaemon daemon) {
      this.daemon = daemon;
      repoMgr = daemon.getRepositoryManager();
    }

    public Object getOverview(String tableName, BitSet options) {
      List<String> repos = repoMgr.getRepositoryUrlList();
      List res = new ArrayList();
      if (repos.size() == 1) {
	res.add("Repository: ");
      } else {
	res.add(repos.size() + " Repositories: ");
      }
      for (Iterator<String> iter = repos.iterator(); iter.hasNext(); ) {
	try {
	  PlatformUtil.DF df = repoMgr.fetchRepositoryDF(iter.next());
	  StringBuilder sb = new StringBuilder();
	  sb.append(StringUtil.sizeKBToString(df.getSize()));
	  sb.append(" (");
	  sb.append(df.getPercentString());
	  sb.append(" full, ");
	  sb.append(StringUtil.sizeKBToString(df.getAvail()));
	  sb.append(" free)");
	  Object s = sb.toString();
 	  if (df.isFullerThan(repoMgr.getDiskFullThreshold())) {
	    s = new StatusTable.DisplayedValue(s)
	      .setColor(Constants.COLOR_RED);
	  } else if (df.isFullerThan(repoMgr.getDiskWarnThreshold())) {
	    s = new StatusTable.DisplayedValue(s)
	      .setColor(Constants.COLOR_ORANGE);
	  }
	  res.add(s);
	} catch (IOException e) {
	  log.warning("Couldn't get repository disk usage: " + e.getMessage());
	  res.add(getUnavailableReason(e));
	}
	if (iter.hasNext()) {
	  res.add(", ");
	}
      }
      return new StatusTable.Reference(res, SERVICE_STATUS_TABLE_NAME);
    }
  }
}
