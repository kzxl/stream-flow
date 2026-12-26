#nullable enable
using System.Drawing;
using System.Windows.Forms;

namespace StreamFlow.Demo.WinForms;

partial class DemoForm
{
    private System.ComponentModel.IContainer? components = null;

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            DisposeRuntime();
            components?.Dispose();
        }

        base.Dispose(disposing);
    }

    #region Windows Form Designer generated code

    private void InitializeComponent()
    {
        components = new System.ComponentModel.Container();
        var headerCellStyle = new DataGridViewCellStyle();
        var defaultCellStyle = new DataGridViewCellStyle();
        var alternatingCellStyle = new DataGridViewCellStyle();
        var quantityCellStyle = new DataGridViewCellStyle();
        var amountCellStyle = new DataGridViewCellStyle();
        var versionCellStyle = new DataGridViewCellStyle();
        var updatedCellStyle = new DataGridViewCellStyle();
        var codeCellStyle = new DataGridViewCellStyle();

        headerPanel = new Panel();
        headerLayout = new TableLayoutPanel();
        titleLabel = new Label();
        runtimePill = new PillLabel();
        connectionPill = new PillLabel();
        cursorLabel = new Label();
        headerBorder = new Panel();
        toolbarPanel = new Panel();
        toolbarLayout = new TableLayoutPanel();
        telemetryFlow = new FlowLayoutPanel();
        rawEventsCell = new TelemetryCell();
        uiRedrawsCell = new TelemetryCell();
        redrawSavedCell = new TelemetryCell();
        staleDroppedCell = new TelemetryCell();
        replayedCell = new TelemetryCell();
        resyncsCell = new TelemetryCell();
        actionsFlow = new FlowLayoutPanel();
        burstButton = new Button();
        replayButton = new Button();
        resyncButton = new Button();
        reconnectButton = new Button();
        toolbarBorder = new Panel();
        logPanel = new Panel();
        logBody = new Panel();
        logTextBox = new TextBox();
        logBorder = new Panel();
        ordersGrid = new DataGridView();
        codeColumn = new DataGridViewTextBoxColumn();
        customerColumn = new DataGridViewTextBoxColumn();
        warehouseColumn = new DataGridViewTextBoxColumn();
        statusColumn = new DataGridViewTextBoxColumn();
        quantityColumn = new DataGridViewTextBoxColumn();
        amountColumn = new DataGridViewTextBoxColumn();
        versionColumn = new DataGridViewTextBoxColumn();
        updatedColumn = new DataGridViewTextBoxColumn();
        ordersBindingSource = new BindingSource(components);
        telemetryTimer = new Timer(components);

        headerPanel.SuspendLayout();
        headerLayout.SuspendLayout();
        toolbarPanel.SuspendLayout();
        toolbarLayout.SuspendLayout();
        telemetryFlow.SuspendLayout();
        actionsFlow.SuspendLayout();
        logPanel.SuspendLayout();
        logBody.SuspendLayout();
        ((System.ComponentModel.ISupportInitialize)ordersGrid).BeginInit();
        ((System.ComponentModel.ISupportInitialize)ordersBindingSource).BeginInit();
        SuspendLayout();

        // headerPanel
        headerPanel.BackColor = Slate.Surface;
        headerPanel.Controls.Add(headerLayout);
        headerPanel.Controls.Add(headerBorder);
        headerPanel.Dock = DockStyle.Top;
        headerPanel.Name = "headerPanel";
        headerPanel.Size = new Size(1160, 56);
        headerPanel.TabIndex = 0;

        // headerLayout
        headerLayout.BackColor = Slate.Surface;
        headerLayout.ColumnCount = 5;
        headerLayout.ColumnStyles.Add(new ColumnStyle(SizeType.AutoSize));
        headerLayout.ColumnStyles.Add(new ColumnStyle(SizeType.AutoSize));
        headerLayout.ColumnStyles.Add(new ColumnStyle(SizeType.Percent, 100F));
        headerLayout.ColumnStyles.Add(new ColumnStyle(SizeType.AutoSize));
        headerLayout.ColumnStyles.Add(new ColumnStyle(SizeType.AutoSize));
        headerLayout.Controls.Add(titleLabel, 0, 0);
        headerLayout.Controls.Add(runtimePill, 1, 0);
        headerLayout.Controls.Add(connectionPill, 3, 0);
        headerLayout.Controls.Add(cursorLabel, 4, 0);
        headerLayout.Dock = DockStyle.Fill;
        headerLayout.Margin = new Padding(0);
        headerLayout.Name = "headerLayout";
        headerLayout.Padding = new Padding(16, 0, 16, 0);
        headerLayout.RowCount = 1;
        headerLayout.RowStyles.Add(new RowStyle(SizeType.Percent, 100F));
        headerLayout.Size = new Size(1160, 55);
        headerLayout.TabIndex = 0;

        // titleLabel
        titleLabel.Anchor = AnchorStyles.Left;
        titleLabel.AutoSize = true;
        titleLabel.Font = new Font("Segoe UI", 13F, FontStyle.Bold, GraphicsUnit.Point);
        titleLabel.ForeColor = Slate.Ink;
        titleLabel.Margin = new Padding(0, 0, 12, 0);
        titleLabel.Name = "titleLabel";
        titleLabel.TabIndex = 0;
        titleLabel.Text = "StreamFlow Live Orders";

        // runtimePill
        runtimePill.Anchor = AnchorStyles.Left;
        runtimePill.BackColor = Slate.Surface;
        runtimePill.FillColor = Slate.InfoBack;
        runtimePill.Font = new Font("Segoe UI Semibold", 8.25F, FontStyle.Regular, GraphicsUnit.Point);
        runtimePill.ForeColor = Slate.InfoText;
        runtimePill.Margin = new Padding(0);
        runtimePill.Name = "runtimePill";
        runtimePill.Padding = new Padding(10, 4, 10, 4);
        runtimePill.TabIndex = 1;
        runtimePill.Text = "runtime";

        // connectionPill
        connectionPill.Anchor = AnchorStyles.Right;
        connectionPill.BackColor = Slate.Surface;
        connectionPill.FillColor = Slate.NeutralBack;
        connectionPill.Font = new Font("Segoe UI Semibold", 8.25F, FontStyle.Regular, GraphicsUnit.Point);
        connectionPill.ForeColor = Slate.Muted;
        connectionPill.Margin = new Padding(0, 0, 12, 0);
        connectionPill.Name = "connectionPill";
        connectionPill.Padding = new Padding(10, 4, 10, 4);
        connectionPill.TabIndex = 2;
        connectionPill.Text = "Disconnected";

        // cursorLabel
        cursorLabel.Anchor = AnchorStyles.Right;
        cursorLabel.AutoSize = true;
        cursorLabel.Font = new Font("Consolas", 9F, FontStyle.Regular, GraphicsUnit.Point);
        cursorLabel.ForeColor = Slate.Muted;
        cursorLabel.Margin = new Padding(0);
        cursorLabel.Name = "cursorLabel";
        cursorLabel.TabIndex = 3;
        cursorLabel.Text = "cursor --:--";

        // headerBorder
        headerBorder.BackColor = Slate.Border;
        headerBorder.Dock = DockStyle.Bottom;
        headerBorder.Name = "headerBorder";
        headerBorder.Size = new Size(1160, 1);
        headerBorder.TabIndex = 1;

        // toolbarPanel
        toolbarPanel.BackColor = Slate.Canvas;
        toolbarPanel.Controls.Add(toolbarLayout);
        toolbarPanel.Controls.Add(toolbarBorder);
        toolbarPanel.Dock = DockStyle.Top;
        toolbarPanel.Name = "toolbarPanel";
        toolbarPanel.Size = new Size(1160, 57);
        toolbarPanel.TabIndex = 1;

        // toolbarLayout
        toolbarLayout.ColumnCount = 3;
        toolbarLayout.ColumnStyles.Add(new ColumnStyle(SizeType.AutoSize));
        toolbarLayout.ColumnStyles.Add(new ColumnStyle(SizeType.Percent, 100F));
        toolbarLayout.ColumnStyles.Add(new ColumnStyle(SizeType.AutoSize));
        toolbarLayout.Controls.Add(telemetryFlow, 0, 0);
        toolbarLayout.Controls.Add(actionsFlow, 2, 0);
        toolbarLayout.Dock = DockStyle.Fill;
        toolbarLayout.Margin = new Padding(0);
        toolbarLayout.Name = "toolbarLayout";
        toolbarLayout.Padding = new Padding(16, 0, 16, 0);
        toolbarLayout.RowCount = 1;
        toolbarLayout.RowStyles.Add(new RowStyle(SizeType.Percent, 100F));
        toolbarLayout.Size = new Size(1160, 56);
        toolbarLayout.TabIndex = 0;

        // telemetryFlow
        telemetryFlow.Anchor = AnchorStyles.Left;
        telemetryFlow.AutoSize = true;
        telemetryFlow.AutoSizeMode = AutoSizeMode.GrowAndShrink;
        telemetryFlow.Controls.Add(rawEventsCell);
        telemetryFlow.Controls.Add(uiRedrawsCell);
        telemetryFlow.Controls.Add(redrawSavedCell);
        telemetryFlow.Controls.Add(staleDroppedCell);
        telemetryFlow.Controls.Add(replayedCell);
        telemetryFlow.Controls.Add(resyncsCell);
        telemetryFlow.Margin = new Padding(0);
        telemetryFlow.Name = "telemetryFlow";
        telemetryFlow.TabIndex = 0;
        telemetryFlow.WrapContents = false;

        ConfigureTelemetryCell(rawEventsCell, "rawEventsCell", "Raw Events", 0);
        ConfigureTelemetryCell(uiRedrawsCell, "uiRedrawsCell", "UI Redraws", 1);
        ConfigureTelemetryCell(redrawSavedCell, "redrawSavedCell", "Redraw Saved", 2);
        ConfigureTelemetryCell(staleDroppedCell, "staleDroppedCell", "Stale Dropped", 3);
        ConfigureTelemetryCell(replayedCell, "replayedCell", "Replayed", 4);
        ConfigureTelemetryCell(resyncsCell, "resyncsCell", "Resyncs", 5);
        resyncsCell.Margin = new Padding(0);

        // actionsFlow
        actionsFlow.Anchor = AnchorStyles.Right;
        actionsFlow.AutoSize = true;
        actionsFlow.AutoSizeMode = AutoSizeMode.GrowAndShrink;
        actionsFlow.Controls.Add(burstButton);
        actionsFlow.Controls.Add(replayButton);
        actionsFlow.Controls.Add(resyncButton);
        actionsFlow.Controls.Add(reconnectButton);
        actionsFlow.Margin = new Padding(0);
        actionsFlow.Name = "actionsFlow";
        actionsFlow.TabIndex = 1;
        actionsFlow.WrapContents = false;

        // burstButton (the single primary action)
        burstButton.BackColor = Slate.Primary;
        burstButton.Cursor = Cursors.Hand;
        burstButton.FlatAppearance.BorderColor = Slate.Primary;
        burstButton.FlatAppearance.MouseDownBackColor = Slate.PrimaryPressed;
        burstButton.FlatAppearance.MouseOverBackColor = Slate.PrimaryHover;
        burstButton.FlatStyle = FlatStyle.Flat;
        burstButton.Font = new Font("Segoe UI Semibold", 9F, FontStyle.Regular, GraphicsUnit.Point);
        burstButton.ForeColor = Color.White;
        burstButton.Margin = new Padding(0);
        burstButton.Name = "burstButton";
        burstButton.Size = new Size(124, 32);
        burstButton.TabIndex = 0;
        burstButton.Text = "Run 2,000 Burst";
        burstButton.UseVisualStyleBackColor = false;

        ConfigureSecondaryButton(replayButton, "replayButton", "Simulate Replay", 128, 1);
        ConfigureSecondaryButton(resyncButton, "resyncButton", "Force Resync", 110, 2);
        ConfigureSecondaryButton(reconnectButton, "reconnectButton", "Reconnect", 96, 3);

        // toolbarBorder
        toolbarBorder.BackColor = Slate.Border;
        toolbarBorder.Dock = DockStyle.Bottom;
        toolbarBorder.Name = "toolbarBorder";
        toolbarBorder.Size = new Size(1160, 1);
        toolbarBorder.TabIndex = 1;

        // logPanel
        logPanel.BackColor = Slate.LogBack;
        logPanel.Controls.Add(logBody);
        logPanel.Controls.Add(logBorder);
        logPanel.Dock = DockStyle.Bottom;
        logPanel.Name = "logPanel";
        logPanel.Size = new Size(1160, 96);
        logPanel.TabIndex = 3;

        // logBody
        logBody.BackColor = Slate.LogBack;
        logBody.Controls.Add(logTextBox);
        logBody.Dock = DockStyle.Fill;
        logBody.Name = "logBody";
        logBody.Padding = new Padding(16, 6, 16, 6);
        logBody.TabIndex = 0;

        // logTextBox
        logTextBox.BackColor = Slate.LogBack;
        logTextBox.BorderStyle = BorderStyle.None;
        logTextBox.Dock = DockStyle.Fill;
        logTextBox.Font = new Font("Consolas", 9F, FontStyle.Regular, GraphicsUnit.Point);
        logTextBox.ForeColor = Slate.Ink;
        logTextBox.Multiline = true;
        logTextBox.Name = "logTextBox";
        logTextBox.ReadOnly = true;
        logTextBox.ScrollBars = ScrollBars.Vertical;
        logTextBox.TabIndex = 0;
        logTextBox.TabStop = false;
        logTextBox.WordWrap = false;

        // logBorder
        logBorder.BackColor = Slate.Border;
        logBorder.Dock = DockStyle.Top;
        logBorder.Name = "logBorder";
        logBorder.Size = new Size(1160, 1);
        logBorder.TabIndex = 1;

        // ordersGrid
        ordersGrid.AllowUserToAddRows = false;
        ordersGrid.AllowUserToDeleteRows = false;
        ordersGrid.AllowUserToResizeRows = false;
        ordersGrid.AutoGenerateColumns = false;
        ordersGrid.BackgroundColor = Slate.Surface;
        ordersGrid.BorderStyle = BorderStyle.None;
        ordersGrid.CellBorderStyle = DataGridViewCellBorderStyle.SingleHorizontal;
        ordersGrid.ColumnHeadersBorderStyle = DataGridViewHeaderBorderStyle.None;
        headerCellStyle.Alignment = DataGridViewContentAlignment.MiddleLeft;
        headerCellStyle.BackColor = Slate.HeaderBack;
        headerCellStyle.Font = new Font("Segoe UI Semibold", 9F, FontStyle.Regular, GraphicsUnit.Point);
        headerCellStyle.ForeColor = Slate.Muted;
        headerCellStyle.Padding = new Padding(8, 0, 8, 0);
        headerCellStyle.SelectionBackColor = Slate.HeaderBack;
        headerCellStyle.SelectionForeColor = Slate.Muted;
        headerCellStyle.WrapMode = DataGridViewTriState.False;
        ordersGrid.ColumnHeadersDefaultCellStyle = headerCellStyle;
        ordersGrid.ColumnHeadersHeight = 34;
        ordersGrid.ColumnHeadersHeightSizeMode = DataGridViewColumnHeadersHeightSizeMode.DisableResizing;
        ordersGrid.Columns.AddRange(new DataGridViewColumn[]
        {
            codeColumn, customerColumn, warehouseColumn, statusColumn, quantityColumn, amountColumn, versionColumn, updatedColumn
        });
        ordersGrid.DataSource = ordersBindingSource;
        defaultCellStyle.Alignment = DataGridViewContentAlignment.MiddleLeft;
        defaultCellStyle.BackColor = Slate.Surface;
        defaultCellStyle.Font = new Font("Segoe UI", 9F, FontStyle.Regular, GraphicsUnit.Point);
        defaultCellStyle.ForeColor = Slate.Ink;
        defaultCellStyle.Padding = new Padding(8, 0, 8, 0);
        defaultCellStyle.SelectionBackColor = Slate.SelectionBack;
        defaultCellStyle.SelectionForeColor = Slate.Ink;
        defaultCellStyle.WrapMode = DataGridViewTriState.False;
        ordersGrid.DefaultCellStyle = defaultCellStyle;
        alternatingCellStyle.BackColor = Slate.Canvas;
        ordersGrid.AlternatingRowsDefaultCellStyle = alternatingCellStyle;
        ordersGrid.Dock = DockStyle.Fill;
        ordersGrid.EnableHeadersVisualStyles = false;
        ordersGrid.GridColor = Slate.Border;
        ordersGrid.MultiSelect = false;
        ordersGrid.Name = "ordersGrid";
        ordersGrid.ReadOnly = true;
        ordersGrid.RowHeadersVisible = false;
        ordersGrid.RowTemplate.Height = 24;
        ordersGrid.SelectionMode = DataGridViewSelectionMode.FullRowSelect;
        ordersGrid.ShowCellToolTips = false;
        ordersGrid.TabIndex = 2;

        // codeColumn
        codeCellStyle.Font = new Font("Consolas", 9F, FontStyle.Regular, GraphicsUnit.Point);
        codeColumn.DataPropertyName = "Code";
        codeColumn.DefaultCellStyle = codeCellStyle;
        codeColumn.HeaderText = "Code";
        codeColumn.MinimumWidth = 90;
        codeColumn.Name = "codeColumn";
        codeColumn.ReadOnly = true;
        codeColumn.Width = 112;

        // customerColumn
        customerColumn.AutoSizeMode = DataGridViewAutoSizeColumnMode.Fill;
        customerColumn.DataPropertyName = "Customer";
        customerColumn.HeaderText = "Customer";
        customerColumn.MinimumWidth = 160;
        customerColumn.Name = "customerColumn";
        customerColumn.ReadOnly = true;

        // warehouseColumn
        warehouseColumn.DataPropertyName = "Warehouse";
        warehouseColumn.HeaderText = "Warehouse";
        warehouseColumn.MinimumWidth = 100;
        warehouseColumn.Name = "warehouseColumn";
        warehouseColumn.ReadOnly = true;
        warehouseColumn.Width = 150;

        // statusColumn
        statusColumn.DataPropertyName = "Status";
        statusColumn.HeaderText = "Status";
        statusColumn.MinimumWidth = 90;
        statusColumn.Name = "statusColumn";
        statusColumn.ReadOnly = true;
        statusColumn.Width = 112;

        // quantityColumn
        quantityCellStyle.Alignment = DataGridViewContentAlignment.MiddleRight;
        quantityCellStyle.Format = "N0";
        quantityColumn.DataPropertyName = "Quantity";
        quantityColumn.DefaultCellStyle = quantityCellStyle;
        quantityColumn.HeaderCell.Style.Alignment = DataGridViewContentAlignment.MiddleRight;
        quantityColumn.HeaderText = "Quantity";
        quantityColumn.MinimumWidth = 80;
        quantityColumn.Name = "quantityColumn";
        quantityColumn.ReadOnly = true;
        quantityColumn.Width = 96;

        // amountColumn
        amountCellStyle.Alignment = DataGridViewContentAlignment.MiddleRight;
        amountCellStyle.Format = "C2";
        amountColumn.DataPropertyName = "Amount";
        amountColumn.DefaultCellStyle = amountCellStyle;
        amountColumn.HeaderCell.Style.Alignment = DataGridViewContentAlignment.MiddleRight;
        amountColumn.HeaderText = "Amount";
        amountColumn.MinimumWidth = 100;
        amountColumn.Name = "amountColumn";
        amountColumn.ReadOnly = true;
        amountColumn.Width = 128;

        // versionColumn
        versionCellStyle.Alignment = DataGridViewContentAlignment.MiddleRight;
        versionCellStyle.Format = "N0";
        versionColumn.DataPropertyName = "Version";
        versionColumn.DefaultCellStyle = versionCellStyle;
        versionColumn.HeaderCell.Style.Alignment = DataGridViewContentAlignment.MiddleRight;
        versionColumn.HeaderText = "Version";
        versionColumn.MinimumWidth = 72;
        versionColumn.Name = "versionColumn";
        versionColumn.ReadOnly = true;
        versionColumn.Width = 88;

        // updatedColumn
        updatedCellStyle.Format = "HH:mm:ss.fff";
        updatedColumn.DataPropertyName = "UpdatedTime";
        updatedColumn.DefaultCellStyle = updatedCellStyle;
        updatedColumn.HeaderText = "Updated";
        updatedColumn.MinimumWidth = 100;
        updatedColumn.Name = "updatedColumn";
        updatedColumn.ReadOnly = true;
        updatedColumn.Width = 128;

        // telemetryTimer
        telemetryTimer.Interval = 150;

        // DemoForm
        AutoScaleDimensions = new SizeF(96F, 96F);
        AutoScaleMode = AutoScaleMode.Dpi;
        BackColor = Slate.Surface;
        ClientSize = new Size(1160, 720);
        Controls.Add(ordersGrid);
        Controls.Add(logPanel);
        Controls.Add(toolbarPanel);
        Controls.Add(headerPanel);
        Font = new Font("Segoe UI", 9F, FontStyle.Regular, GraphicsUnit.Point);
        ForeColor = Slate.Ink;
        MinimumSize = new Size(980, 560);
        Name = "DemoForm";
        StartPosition = FormStartPosition.CenterScreen;
        Text = "StreamFlow Live Orders";

        headerPanel.ResumeLayout(false);
        headerLayout.ResumeLayout(false);
        headerLayout.PerformLayout();
        telemetryFlow.ResumeLayout(false);
        actionsFlow.ResumeLayout(false);
        toolbarLayout.ResumeLayout(false);
        toolbarLayout.PerformLayout();
        toolbarPanel.ResumeLayout(false);
        logBody.ResumeLayout(false);
        logBody.PerformLayout();
        logPanel.ResumeLayout(false);
        ((System.ComponentModel.ISupportInitialize)ordersGrid).EndInit();
        ((System.ComponentModel.ISupportInitialize)ordersBindingSource).EndInit();
        ResumeLayout(false);
    }

    private static void ConfigureTelemetryCell(TelemetryCell cell, string name, string caption, int tabIndex)
    {
        cell.BackColor = Slate.Surface;
        cell.BorderColor = Slate.Border;
        cell.Caption = caption;
        cell.CaptionColor = Slate.Subtle;
        cell.Font = new Font("Consolas", 9.5F, FontStyle.Bold, GraphicsUnit.Point);
        cell.ForeColor = Slate.Ink;
        cell.Margin = new Padding(0, 0, 6, 0);
        cell.Name = name;
        cell.Size = new Size(98, 40);
        cell.TabIndex = tabIndex;
        cell.Text = "0";
    }

    private static void ConfigureSecondaryButton(Button button, string name, string text, int width, int tabIndex)
    {
        button.BackColor = Slate.Surface;
        button.Cursor = Cursors.Hand;
        button.FlatAppearance.BorderColor = Slate.BorderStrong;
        button.FlatAppearance.MouseDownBackColor = Slate.HeaderBack;
        button.FlatAppearance.MouseOverBackColor = Slate.Canvas;
        button.FlatStyle = FlatStyle.Flat;
        button.Font = new Font("Segoe UI Semibold", 9F, FontStyle.Regular, GraphicsUnit.Point);
        button.ForeColor = Slate.Ink;
        button.Margin = new Padding(8, 0, 0, 0);
        button.Name = name;
        button.Size = new Size(width, 32);
        button.TabIndex = tabIndex;
        button.Text = text;
        button.UseVisualStyleBackColor = false;
    }

    #endregion

    private Panel headerPanel = null!;
    private TableLayoutPanel headerLayout = null!;
    private Label titleLabel = null!;
    private PillLabel runtimePill = null!;
    private PillLabel connectionPill = null!;
    private Label cursorLabel = null!;
    private Panel headerBorder = null!;
    private Panel toolbarPanel = null!;
    private TableLayoutPanel toolbarLayout = null!;
    private FlowLayoutPanel telemetryFlow = null!;
    private TelemetryCell rawEventsCell = null!;
    private TelemetryCell uiRedrawsCell = null!;
    private TelemetryCell redrawSavedCell = null!;
    private TelemetryCell staleDroppedCell = null!;
    private TelemetryCell replayedCell = null!;
    private TelemetryCell resyncsCell = null!;
    private FlowLayoutPanel actionsFlow = null!;
    private Button burstButton = null!;
    private Button replayButton = null!;
    private Button resyncButton = null!;
    private Button reconnectButton = null!;
    private Panel toolbarBorder = null!;
    private Panel logPanel = null!;
    private Panel logBody = null!;
    private TextBox logTextBox = null!;
    private Panel logBorder = null!;
    private DataGridView ordersGrid = null!;
    private DataGridViewTextBoxColumn codeColumn = null!;
    private DataGridViewTextBoxColumn customerColumn = null!;
    private DataGridViewTextBoxColumn warehouseColumn = null!;
    private DataGridViewTextBoxColumn statusColumn = null!;
    private DataGridViewTextBoxColumn quantityColumn = null!;
    private DataGridViewTextBoxColumn amountColumn = null!;
    private DataGridViewTextBoxColumn versionColumn = null!;
    private DataGridViewTextBoxColumn updatedColumn = null!;
    private BindingSource ordersBindingSource = null!;
    private Timer telemetryTimer = null!;
}
