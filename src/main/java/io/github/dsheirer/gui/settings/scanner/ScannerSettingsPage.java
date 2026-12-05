/*
 * *****************************************************************************
 * Copyright (C) 2014-2026 Dennis Sheirer
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>
 * ****************************************************************************
 */

package io.github.dsheirer.gui.settings.scanner;

import io.github.dsheirer.gui.preference.scanner.ScannerLinkPreferenceEditor;
import io.github.dsheirer.gui.settings.SettingsPage;
import io.github.dsheirer.gui.settings.SettingsPageType;
import io.github.dsheirer.settings.Settings;

/**
 * Rod build: Settings > Services > Scanner - the scanner SDR-Trunk reports to (status and remote control from the
 * scanner's admin page). Separate from the streaming configurations.
 */
public class ScannerSettingsPage extends SettingsPage
{
    public ScannerSettingsPage(Settings settings)
    {
        super(SettingsPageType.SCANNER, settings);
        addContent(new ScannerLinkPreferenceEditor());
    }
}
